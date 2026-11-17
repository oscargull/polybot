"""
Stateless business logic for the market discovery pipeline.

Shared by monitor/market_watch.py (discovery scan) and monitor/market_sync.py
(metric refresh).  Also provides the deterministic gate logic that Scout's
pre-LLM filter uses, so there is one source of truth for what "passes".

Tag topology note: Polymarket attaches tags to *events*, not markets.  When we
upsert a market we resolve its tags from the parent event.  Both the event's
tag_ids and the event row itself are upserted so the tags table is populated
bottom-up from real, filtered markets.
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime
from typing import Any

from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy import func
from sqlalchemy.ext.asyncio import AsyncConnection

from src.config.config import settings
from src.storage.models import events, markets, tags

logger = logging.getLogger("polybot.services.market_service")


# ──────────────────────────────────────────────────────────────────────────
# Gate logic (shared by monitor/ sync jobs and Scout)
# ──────────────────────────────────────────────────────────────────────────

def compute_age_days(created_date: datetime | None) -> float | None:
    """Days between *created_date* and now. None if created_date is None."""
    if created_date is None:
        return None
    return (datetime.now(UTC) - created_date).total_seconds() / 86400.0


def passes_gates(
    *,
    liquidity: float | None,
    volume_24h: float | None,
    age_days: float | None,
    resolved: bool = False,
) -> tuple[bool, list[str]]:
    """
    Deterministic pre-filter from [markets] config.

    Returns ``(passed, reasons)``. ``reasons`` is empty on pass, populated
    with short flag strings on fail (e.g. ``low_liquidity``, ``too_old``).
    Used by both the sync job (should this market enter the DB?) and Scout's
    pre-LLM filter (should I call the model on this?).

    A market that is too young (below ``min_market_age_days``) is normally
    rejected to avoid flash-in-the-pan markets, BUT if its 24h volume exceeds
    ``high_volume_age_bypass``, the age gate is waived — this catches breaking
    news markets that are already generating massive volume on day one.
    """
    gates = settings.markets
    reasons: list[str] = []

    if resolved:
        reasons.append("already_resolved")
    if liquidity is not None and liquidity < gates.min_liquidity:
        reasons.append("low_liquidity")
    if volume_24h is not None and volume_24h < gates.min_volume_24h:
        reasons.append("low_volume_24h")
    if (
        age_days is not None
        and age_days < gates.min_market_age_days
        and not (volume_24h is not None and volume_24h >= gates.high_volume_age_bypass)
    ):
        reasons.append("too_young")
    if age_days is not None and age_days > gates.max_market_age_days:
        reasons.append("too_old")

    return (len(reasons) == 0, reasons)


# ──────────────────────────────────────────────────────────────────────────
# Upsert helpers (SQLAlchemy Core + asyncpg)
# ──────────────────────────────────────────────────────────────────────────

async def upsert_tags(
    conn: AsyncConnection,
    tag_rows: list[dict[str, Any]],
) -> None:
    """
    Bulk upsert tag rows into the ``tags`` table.

    Each dict should have ``id``, ``slug``, ``label``.
    Uses ``on_conflict_do_update`` so re-syncs refresh the label/slug.
    """
    if not tag_rows:
        return

    stmt = pg_insert(tags).values(tag_rows)
    stmt = stmt.on_conflict_do_update(
        index_elements=[tags.c.id],
        set_={
            "slug": stmt.excluded.slug,
            "label": stmt.excluded.label,
            "synced_at": datetime.now(UTC),
        },
    )
    await conn.execute(stmt)


async def upsert_event(
    conn: AsyncConnection,
    *,
    event_id: str,
    slug: str | None = None,
    title: str | None = None,
    tag_ids: list[int] | None = None,
    active: bool = True,
    start_date: datetime | None = None,
    end_date: datetime | None = None,
) -> None:
    """Upsert a single event row."""
    stmt = pg_insert(events).values(
        id=event_id,
        slug=slug,
        title=title,
        tag_ids=tag_ids,
        active=active,
        start_date=start_date,
        end_date=end_date,
        last_synced_at=datetime.now(UTC),
    )
    stmt = stmt.on_conflict_do_update(
        index_elements=[events.c.id],
        set_={
            "slug": stmt.excluded.slug,
            "title": stmt.excluded.title,
            "tag_ids": stmt.excluded.tag_ids,
            "active": stmt.excluded.active,
            "start_date": stmt.excluded.start_date,
            "end_date": stmt.excluded.end_date,
            "last_synced_at": datetime.now(UTC),
        },
    )
    await conn.execute(stmt)


async def upsert_market(
    conn: AsyncConnection,
    *,
    market_id: str,
    event_id: str | None = None,
    tag_ids: list[int] | None = None,
    slug: str | None = None,
    question: str | None = None,
    liquidity: float | None = None,
    volume_24h: float | None = None,
    end_date: datetime | None = None,
    created_date: datetime | None = None,
    resolved: bool = False,
) -> bool:
    """
    Upsert a single market row atomically via ``ON CONFLICT DO UPDATE``.
    Uses a savepoint so a failure on one market doesn't poison the
    transaction for the rest of the batch.

    Returns ``True`` if this was a *new* market (insert), ``False`` if it
    was an update.  Detection is via a pre-check SELECT inside the savepoint.
    """
    now = datetime.now(UTC)

    values = {
        "id": market_id,
        "event_id": event_id,
        "tag_ids": tag_ids,
        "slug": slug,
        "question": question,
        "liquidity": liquidity,
        "volume_24h": volume_24h,
        "end_date": end_date,
        "created_date": created_date,
        "resolved": resolved,
        "last_synced_at": now,
    }

    async with conn.begin_nested():
        existing = await conn.execute(
            markets.select().where(markets.c.id == market_id)
        )
        is_new = existing.first() is None

        stmt = pg_insert(markets).values(**values)
        stmt = stmt.on_conflict_do_update(
            index_elements=[markets.c.id],
            set_={
                "event_id": stmt.excluded.event_id,
                "tag_ids": stmt.excluded.tag_ids,
                "slug": stmt.excluded.slug,
                "question": stmt.excluded.question,
                "liquidity": stmt.excluded.liquidity,
                "volume_24h": stmt.excluded.volume_24h,
                "end_date": stmt.excluded.end_date,
                "created_date": stmt.excluded.created_date,
                "resolved": stmt.excluded.resolved,
                "last_synced_at": now,
            },
        )
        await conn.execute(stmt)

    return is_new



async def write_screening_result(
    conn: AsyncConnection,
    *,
    market_id: str,
    screened: bool,
    screen_relevance_score: float | None = None,
    screen_confidence: float | None = None,
    screen_flagged_reasons: list[str] | None = None,
) -> None:
    """Write Scout's screening verdict back to the market row."""
    await conn.execute(
        markets.update()
        .where(markets.c.id == market_id)
        .values(
            screened=screened,
            screened_at=datetime.now(UTC),
            screen_relevance_score=screen_relevance_score,
            screen_confidence=screen_confidence,
            screen_flagged_reasons=screen_flagged_reasons,
        )
    )


# ──────────────────────────────────────────────────────────────────────────
# Query helpers for the refresh job
# ──────────────────────────────────────────────────────────────────────────

async def get_markets_for_refresh(conn: AsyncConnection) -> list[dict]:
    """
    Markets worth re-querying from Gamma:
    - Never screened (screened IS NULL)
    - Screened and passed (screened = true)
    Skips stale rejections (screened = false) — they only get rescreened if
    the refresh detects a gate-crossing (handled by the caller).
    """
    result = await conn.execute(
        markets.select().where(
            (markets.c.screened.is_(None))
            | (markets.c.screened.is_(True))
        ).columns(
            markets.c.id,
            markets.c.liquidity,
            markets.c.volume_24h,
            markets.c.screened,
            markets.c.screen_relevance_score,
        )
    )
    return [dict(row._mapping) for row in result.fetchall()]
