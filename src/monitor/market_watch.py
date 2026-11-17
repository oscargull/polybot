# monitor/market_watch.py
"""
Market discovery scan (dec-003 sweep tier).

Polls Gamma for new + active markets 2x/day, applies deterministic gates,
upserts markets + events + tags to the DB (bottom-up tag population), and
hands qualifying markets to Scout for LLM screening.

Tags live on *events* in Polymarket's data model, so we fetch events and
resolve tags from there.  Markets inherit their parent event's tag_ids.

Run::

    uv run python -m src.monitor.market_watch
"""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime
from typing import Any

from polymarket import Event, Market

from src.dto.market_candidate import MarketCandidate
from src.agents.models.qwen import QwenClient
from src.agents.scout import ScoutAgent
from src.config.config import settings
from src.platform.market_data_client import MarketDataClient
from src.services.market_service import (
    compute_age_days,
    passes_gates,
    upsert_event,
    upsert_market,
    upsert_tags,
    write_screening_result,
)
from src.storage.db import get_session_factory

logger = logging.getLogger("polybot.monitor.market_watch")


def _extract_tag_rows(event: Event) -> list[dict[str, Any]]:
    """Build tag-upsert dicts from an event's tags, excluding blocklisted tags.

    Blocklisted tags (settings.markets.tag_blocklist) are too broad to carry
    discriminative value — they are dropped before persistence so they never
    enter the tags table, events.tag_ids, or markets.tag_ids.
    """
    blocklist = set(settings.markets.tag_blocklist)
    return [
        {
            "id": int(t.id) if t.id is not None else 0,
            "slug": t.slug,
            "label": t.label,
        }
        for t in event.tags
        if t.id is not None and int(t.id) not in blocklist
    ]


def _extract_tag_ids(event: Event) -> list[int]:
    """Numeric tag IDs from an event, excluding blocklisted tags."""
    blocklist = set(settings.markets.tag_blocklist)
    return [int(t.id) for t in event.tags if t.id is not None and int(t.id) not in blocklist]


def _market_metric(market: Market, key: str) -> float | None:
    """Safely pull a numeric metric from the SDK Market model."""
    val = getattr(market.metrics, key, None)
    if val is None:
        return None
    return float(val)


def _market_state_date(market: Market, key: str) -> datetime | None:
    """Safely pull a datetime from market.state."""
    return getattr(market.state, key, None)


async def _process_market(
    conn,
    market: Market,
    event: Event,
    scout: ScoutAgent,
    active_watch_tag_ids: list[str],
    ) -> bool:
    """
    Gate → upsert → (maybe) screen a single market.

    Returns True if the market passed gates and was processed (upserted +
    possibly screened), False if it was gate-rejected.
    """
    tag_ids = _extract_tag_ids(event)
    liquidity = _market_metric(market, "liquidity")
    volume_24h = _market_metric(market, "volume_24hr")
    created = _market_state_date(market, "start_date")
    age_days = compute_age_days(created)
    resolved = bool(market.state.closed)

    passed, reasons = passes_gates(
        liquidity=liquidity,
        volume_24h=volume_24h,
        age_days=age_days,
        resolved=resolved,
    )

    if not passed:
        logger.debug(
            "market %s failed gates: %s — skipping", market.id, reasons
        )
        return False

    # --- Bottom-up tag/event population FIRST: the market row has an FK
    # to events, so the parent event must exist before we upsert the market.
    # Still only for markets that passed gates (dec-005 principle). ---
    await upsert_tags(conn, _extract_tag_rows(event))
    await upsert_event(
        conn,
        event_id=str(event.id),
        slug=event.slug,
        title=event.title,
        tag_ids=tag_ids,
        active=bool(event.state.active),
        start_date=getattr(event.schedule, "start_date", None),
        end_date=getattr(event.schedule, "end_date", None),
    )

    is_new = await upsert_market(
        conn,
        market_id=str(market.id),
        event_id=str(event.id) if event.id else None,
        tag_ids=tag_ids,
        slug=market.slug,
        question=market.question,
        liquidity=liquidity,
        volume_24h=volume_24h,
        end_date=_market_state_date(market, "end_date"),
        created_date=created,
        resolved=resolved,
    )

    if is_new:
        logger.info("New market discovered: %s — %s", market.id, market.question)

    # Check screened status from DB to decide if Scout should run.
    from src.storage.models import markets as markets_table
    row = (await conn.execute(
        markets_table.select().where(markets_table.c.id == str(market.id))
    )).first()

    if row and row._mapping.get("screened") is not None:
        # Already screened — skip (metric refresh handles rescreening).
        return True

    # --- Scout screening ---
    candidate = MarketCandidate(
        id=str(market.id),
        question=market.question,
        tag_ids=[str(t) for t in tag_ids],
        liquidity=liquidity,
        volume_24h=volume_24h,
        age_days=age_days,
        resolved=resolved,
    )

    result = await scout.run(candidate, active_watch_tag_ids)

    if result is None:
        logger.warning("Scout returned None for market %s — leaving unscreened", market.id)
        return True

    passed_screen = result.screen_relevance_score >= settings.markets.min_screen_relevance

    await write_screening_result(
        conn,
        market_id=str(market.id),
        screened=passed_screen,
        screen_relevance_score=result.screen_relevance_score,
        screen_confidence=result.screen_confidence,
        screen_flagged_reasons=result.screen_flagged_reasons,
    )
    logger.info(
        "Scout screened market %s: score=%.2f confidence=%.2f pass=%s reasons=%s",
        market.id,
        result.screen_relevance_score,
        result.screen_confidence,
        passed_screen,
        result.screen_flagged_reasons,
    )

    return True


async def run_discovery_scan(
    *,
    scout: ScoutAgent | None = None,
    active_watch_tag_ids: list[str] | None = None,
) -> None:
    """
    Main discovery scan.  Fetches active events from Gamma (which carry both
    tags and child markets), applies deterministic gates, upserts qualifying
    markets + events + tags, and runs Scout on unscreened markets.

    ``scout`` and ``active_watch_tag_ids`` are injectable for testing; in
    production they default to a live QwenClient-backed Scout and an empty
    watchlist (no active tags yet — first scan seeds the DB).
    """
    mdc = MarketDataClient()
    if scout is None:
        scout = ScoutAgent(client=QwenClient())
    if active_watch_tag_ids is None:
        active_watch_tag_ids = []

    session_factory = get_session_factory()

    # Stream events one at a time instead of draining the full dataset into
    # memory.  Each event gets its own short-lived transaction so that both
    # the event payload and its DB side-effects are released before the next
    # page is fetched — keeping peak memory at one page instead of the entire
    # Gamma response.
    total_events = 0
    total_markets = 0
    total_passed = 0
    total_screened = 0

    logger.info("Discovery scan: streaming active events from Gamma...")

    async for event in mdc.iter_events(
        min_liquidity=settings.markets.min_liquidity,
        min_volume=settings.markets.min_volume_24h,
        tag_ids=settings.markets.tag_allowlist or None,
    ):
        total_events += 1

        async with session_factory() as session:
            async with session.begin():
                conn = await session.connection()

                for market in event.markets:
                    total_markets += 1
                    try:
                        # Savepoint per market: any failure (SQL, Scout, etc.)
                        # rolls back only this market's work and leaves the
                        # outer transaction clean for the rest of the batch.
                        async with conn.begin_nested():
                            was_processed = await _process_market(
                                conn, market, event, scout, active_watch_tag_ids,
                            )
                            if was_processed:
                                total_passed += 1
                                total_screened += 1
                    except Exception:
                        logger.exception(
                            "Error processing market %s in event %s",
                            market.id, event.id,
                        )

    logger.info(
        "Discovery scan complete: %d events seen, %d markets seen, %d passed gates, %d newly screened",
        total_events, total_markets, total_passed, total_screened,
    )


async def _main() -> None:
    """CLI entry point."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(name)s %(levelname)s %(message)s",
    )
    await run_discovery_scan()


if __name__ == "__main__":
    asyncio.run(_main())
