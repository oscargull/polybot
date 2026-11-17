# monitor/market_sync.py
"""
Market metric refresh (dec-003 sweep tier).

Re-queries existing markets in the DB against Gamma to refresh liquidity /
volume / resolved status.  If a market's metrics have shifted significantly
since last screening, it triggers a rescreen by resetting ``screened`` to NULL.

Cadence: more frequent than the discovery scan (e.g. every 15-30 min),
because it needs to catch gate-crossings and volume spikes promptly.

Run::

    uv run python -m src.monitor.market_sync
"""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime

from src.config.config import settings
from src.platform.market_data_client import MarketDataClient
from src.services.market_service import (
    compute_age_days,
    passes_gates,
    upsert_market,
)
from src.storage.db import get_session_factory
from src.storage.models import markets as markets_table

logger = logging.getLogger("polybot.monitor.market_sync")

# Heuristic: if volume_24h changed by more than this factor since the last
# screen, the market's context has drifted enough to warrant a rescreen.
DELTA_RESCREEN_FACTOR = 2.0


def _should_rescreen(
    old: dict,
    new_liquidity: float | None,
    new_volume_24h: float | None,
    new_resolved: bool,
) -> tuple[bool, str | None]:
    """
    Decide whether a refreshed market needs Scout rescreening.

    Triggers:
    - Gate-crossing: was below min_liquidity at last screen, now above it.
    - Significant delta: volume_24h changed by >DELTA_RESCREEN_FACTOR.
    - Resolved since last sync.

    Returns ``(should_rescreen, reason)``.
    """
    old_liquidity = old.get("liquidity")
    old_volume = old.get("volume_24h")
    was_resolved = old.get("resolved", False)

    # Gate-crossing on liquidity (the main discovery filter).
    if (
        old_liquidity is not None
        and old_liquidity < settings.markets.min_liquidity
        and new_liquidity is not None
        and new_liquidity >= settings.markets.min_liquidity
    ):
        return True, "gate_crossing_liquidity"

    # Significant volume delta.
    if (
        old_volume is not None
        and new_volume_24h is not None
        and old_volume > 0
        and (new_volume_24h / old_volume) >= DELTA_RESCREEN_FACTOR
    ):
        return True, "volume_delta"

    # Newly resolved.
    if not was_resolved and new_resolved:
        return True, "newly_resolved"

    return False, None


async def run_metric_refresh() -> None:
    """
    Refresh metrics on existing market rows and trigger rescreening when
    conditions warrant it.

    Targets:
    - ``screened IS NULL`` — never screened, might pass now.
    - ``screened = true``  — previously passed, might need rescreen.
    Skips ``screened = false`` unless a gate-crossing is detected (checked
    after the metric refresh).
    """
    mdc = MarketDataClient()
    session_factory = get_session_factory()

    refreshed = 0
    rescreened = 0
    errors = 0

    async with session_factory() as session:
        # First: refresh markets that are unscreened or previously passed.
        result = await session.execute(
            markets_table.select().where(
                (markets_table.c.screened.is_(None))
                | (markets_table.c.screened.is_(True))
            )
        )
        rows = result.fetchall()

        # Also grab stale rejections (screened=false) so we can check for
        # gate-crossings — but only refresh their metrics, don't rescreen
        # unless they crossed.
        result_rejected = await session.execute(
            markets_table.select().where(markets_table.c.screened.is_(False))
        )
        rejected_rows = result_rejected.fetchall()

        all_rows = rows + rejected_rows
        logger.info(
            "Metric refresh: %d active + %d rejected markets to check",
            len(rows), len(rejected_rows),
        )

        for row in all_rows:
            market_id = row._mapping["id"]
            try:
                market = await mdc.get_market(market_id)
            except Exception:
                logger.debug("Could not fetch market %s from Gamma", market_id)
                errors += 1
                continue

            new_liquidity = (
                float(market.metrics.liquidity)
                if market.metrics.liquidity is not None
                else None
            )
            new_volume = (
                float(market.metrics.volume_24hr)
                if getattr(market.metrics, "volume_24hr", None) is not None
                else None
            )
            new_resolved = bool(market.state.closed)

            old_dict = dict(row._mapping)

            should, reason = _should_rescreen(
                old_dict, new_liquidity, new_volume, new_resolved,
            )

            if should:
                # Reset to unscreened so the next discovery scan or Scout
                # invocation re-evaluates this market.
                await session.execute(
                    markets_table.update()
                    .where(markets_table.c.id == market_id)
                    .values(
                        screened=None,
                        screened_at=None,
                        screen_relevance_score=None,
                        screen_confidence=None,
                        screen_flagged_reasons=None,
                    )
                )
                rescreened += 1
                logger.info(
                    "Market %s flagged for rescreen: %s", market_id, reason,
                )

            # Refresh the live metrics regardless.
            await upsert_market(
                await session.connection(),
                market_id=market_id,
                event_id=str(market.events[0].id) if market.events else None,
                tag_ids=old_dict.get("tag_ids"),
                slug=market.slug,
                question=market.question,
                liquidity=new_liquidity,
                volume_24h=new_volume,
                end_date=getattr(market.state, "end_date", None),
                created_date=getattr(market.state, "start_date", None),
                resolved=new_resolved,
            )
            refreshed += 1

        await session.commit()

    logger.info(
        "Metric refresh complete: %d refreshed, %d flagged for rescreen, %d errors",
        refreshed, rescreened, errors,
    )


async def _main() -> None:
    """CLI entry point."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(name)s %(levelname)s %(message)s",
    )
    await run_metric_refresh()


if __name__ == "__main__":
    asyncio.run(_main())
