"""
Database operations for the ingest pipeline.

Inserts raw stream payloads into ``data_items`` and resolves channel
names to ``subscriptions.id``.  Called by the orchestrator (or Clerk
step) after translating a ``StreamItem`` -- not wired yet.

Follows the same explicit-SQL / AsyncConnection pattern as
``market_service.py``: no ORM, caller owns the transaction.
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncConnection

from src.storage.models import (
    data_item_market_scores,
    data_items,
    markets,
    subscriptions,
    watchlist,
)
from src.agents.contracts import MarketCandidate
from src.config.config import settings

logger = logging.getLogger("polybot.services.data_ingest")


async def get_subscription_id(
    conn: AsyncConnection,
    channel_name: str,
) -> int | None:
    """Resolve a channel name to its ``subscriptions.id``."""
    stmt = select(subscriptions.c.id).where(
        subscriptions.c.channel_name == channel_name
    )
    result = await conn.execute(stmt)
    row = result.first()
    return row.id if row else None


def _parse_timestamp(raw: Any) -> datetime | None:
    if raw is None:
        return None
    if isinstance(raw, datetime):
        return raw
    try:
        return datetime.fromisoformat(str(raw))
    except (ValueError, TypeError):
        return None


def _build_row(
    message_id: str,
    payload: dict[str, Any],
    subscription_id: int,
) -> dict[str, Any]:
    """Map a decoded stream payload to a ``data_items`` row dict."""
    return {
        "id": str(payload.get("id", message_id)),
        "source": payload.get("source", "unknown"),
        "content": payload.get("content", ""),
        "author": payload.get("author"),
        "url": payload.get("url"),
        "fetched_at": datetime.now(UTC),
        "timestamp": _parse_timestamp(payload.get("timestamp")),
        "embedding": payload.get("embedding"),
        "embedding_model": payload.get("embedding_model"),
        "relevance_score": payload.get("relevance_score"),
        "author_followers": payload.get("author_followers"),
        "author_account_age_days": payload.get("author_account_age_days"),
        "engagement_score": payload.get("engagement_score"),
        "raw_metadata": payload.get("raw_metadata"),
        "subscription_id": subscription_id,
    }


async def insert_data_item(
    conn: AsyncConnection,
    message_id: str,
    payload: dict[str, Any],
    subscription_id: int,
) -> str | None:
    """
    Insert one decoded stream entry into ``data_items``.

    Uses ``on_conflict_do_nothing`` on the primary key (stream message id)
    so redelivered entries are idempotent.

    Returns the row id on insert, ``None`` if it already existed.
    """
    row = _build_row(message_id, payload, subscription_id)
    stmt = pg_insert(data_items).values(**row)
    stmt = stmt.on_conflict_do_nothing(index_elements=[data_items.c.id])
    result = await conn.execute(stmt)
    if result.rowcount > 0:
        logger.debug("Inserted data_item id=%s", row["id"])
        return row["id"]
    logger.debug("data_item id=%s already exists, skipped", row["id"])
    return None


async def insert_scores(
    conn: AsyncConnection,
    scores: list[dict[str, Any]],
) -> None:
    """
    Bulk insert ``data_item_market_scores`` rows (Clerk output).

    Each dict should match the table shape: ``dataitem_id``, ``market_id``,
    ``score``, ``rationale``, ``matched_tag_ids``.
    """
    if not scores:
        return
    stmt = pg_insert(data_item_market_scores).values(scores)
    stmt = stmt.on_conflict_do_nothing()
    await conn.execute(stmt)


async def mark_discarded(
    conn: AsyncConnection,
    dataitem_id: str,
) -> None:
    """Flag a data item as discarded (below Clerk's discard threshold)."""
    stmt = (
        data_items.update()
        .where(data_items.c.id == dataitem_id)
        .values(discarded=True)
    )
    await conn.execute(stmt)


# ──────────────────────────────────────────────────────────────────────────
# Tag-first pre-filter (idea-002)
# ──────────────────────────────────────────────────────────────────────────

async def get_active_channels(conn: AsyncConnection) -> list[dict]:
    """
    Return all active subscription channel names + their tag_ids.
    Used by the orchestrator to dynamically build the ingestor set.
    """
    result = await conn.execute(
        select(
            subscriptions.c.channel_name,
            subscriptions.c.id,
            subscriptions.c.tag_ids,
        ).where(subscriptions.c.status == "active")
    )
    return [dict(row._mapping) for row in result.fetchall()]


async def resolve_market_candidates(
    conn: AsyncConnection,
    *,
    tag_ids: list[int],
) -> list[MarketCandidate]:
    """
    Tag-first pre-filter (idea-002): find currently-watched markets whose
    tag_ids overlap with the given subscription's tag_ids.

    Returns a list of ``MarketCandidate`` objects ready for ClerkInput —
    each carries the market_id, question, and the specific tags shared.
    """
    if not tag_ids:
        return []

    # Latest watchlist status per market_id.
    latest = (
        select(watchlist.c.market_id)
        .distinct(watchlist.c.market_id)
 .order_by(watchlist.c.market_id, watchlist.c.id.desc())
    ).subquery()

    # Markets that are actively watched AND share at least one tag.
    # PostgreSQL array overlap operator: &&
    result = await conn.execute(
        select(markets.c.id, markets.c.question, markets.c.tag_ids)
        .join(latest, markets.c.id == latest.c.market_id)
        .where(markets.c.tag_ids.op("&&")(tag_ids))
    )

    candidates: list[MarketCandidate] = []
    for row in result.fetchall():
        m = row._mapping
        market_tags = set(m.get("tag_ids") or [])
        shared = market_tags & set(tag_ids)
        if shared:
            candidates.append(
                MarketCandidate(
                    market_id=m["id"],
                    question=m.get("question") or "",
                    shared_tag_ids=[str(t) for t in shared],
                )
            )
    # Rank by overlap breadth (more shared tags = stronger match) and
    # cap to the configured max so Clerk prompts stay bounded.
    max_candidates = settings.markets.clerk_max_candidates
    candidates.sort(key=lambda c: len(c.shared_tag_ids), reverse=True)
    return candidates[:max_candidates]
