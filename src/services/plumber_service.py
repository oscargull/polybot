"""
Persistence layer for Plumber decisions.

Handles the transaction-ordered write chain:
    agent_runs → plumber_actions → watchlist / thresholds / subscriptions

All functions take an ``AsyncConnection`` (not a session) so the caller
controls the transaction boundary.  Before/after state snapshots are
captured internally so the caller doesn't need to pre-fetch.

The orchestrator pattern is::

    result = await plumber.decide_watch(inp)
    if result:
        run_id = await create_agent_run(
            conn, trigger_type="scheduled", model_used="MiniMax-M3",
            total_tokens=result.total_tokens,
        )
        await apply_watch(
            conn, agent_run_id=run_id,
            decision=result.parsed, market_id=market_id,
        )
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncConnection

from src.agents.contracts import (
    PlumberChannelDecision,
    PlumberThresholdAdjustment,
    PlumberWatchDecision,
)
from src.storage.models import (
    agent_runs,
    markets,
    plumber_actions,
    subscriptions,
    thresholds,
    watchlist,
)

logger = logging.getLogger("polybot.services.plumber_service")

DEFAULT_THRESHOLD = 0.5


def _json_safe(obj: Any) -> Any:
    """Recursively convert a DB row mapping to JSON-serializable types.

    Handles datetime, Decimal, and other non-native types that SQLAlchemy
    returns in row mappings.  Required before writing ``before_state``
    snapshots into JSONB columns — json.dumps() can't serialize datetime.
    """
    from datetime import date as _date, datetime as _dt
    from decimal import Decimal as _Dec

    if isinstance(obj, dict):
        return {k: _json_safe(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_json_safe(v) for v in obj]
    if isinstance(obj, (_dt, _date)):
        return obj.isoformat()
    if isinstance(obj, _Dec):
        return float(obj)
    return obj


# ──────────────────────────────────────────────────────────────────────────
# Translation: domain/DB shape → Plumber input contracts
# ──────────────────────────────────────────────────────────────────────────

async def build_watch_input(
    conn: AsyncConnection,
    *,
    market_id: str,
    scout_output_summary: dict[str, Any] | None = None,
) -> dict[str, Any] | None:
    """
    Gather market row + current watchlist digest into the kwargs for
    ``PlumberWatchInput``.  Returns ``None`` if the market doesn't exist.
    """
    row = (
        await conn.execute(markets.select().where(markets.c.id == market_id))
    ).first()
    if row is None:
        return None

    m = row._mapping
    return {
        "market_id": market_id,
        "question": m.get("question") or "",
        "tag_ids": [str(t) for t in (m.get("tag_ids") or [])],
        "liquidity": m.get("liquidity") or 0.0,
        "volume_24h": m.get("volume_24h") or 0.0,
        "scout_relevance_score": m.get("screen_relevance_score") or 0.0,
        "scout_flagged_reasons": m.get("screen_flagged_reasons") or [],
        "current_watchlist_summary": await _watchlist_digest(conn),
    }


async def _watchlist_digest(conn: AsyncConnection) -> str:
    """Short text summary of currently watched markets for redundancy checks."""
    latest = (
        select(watchlist.c.market_id, watchlist.c.status)
        .distinct(watchlist.c.market_id)
        .order_by(watchlist.c.market_id, watchlist.c.id.desc())
    ).subquery()

    result = await conn.execute(
        select(markets.c.question)
        .join(latest, markets.c.id == latest.c.market_id)
        .where(latest.c.status.is_(True))
        .limit(10)
    )
    questions = [r[0] for r in result.fetchall() if r[0]]
    if not questions:
        return "No markets currently watched."
    return "Currently watched: " + "; ".join(questions)


# ──────────────────────────────────────────────────────────────────────────
# Audit parent: agent_runs
# ──────────────────────────────────────────────────────────────────────────

async def create_agent_run(
    conn: AsyncConnection,
    *,
    trigger_type: str,
    model_used: str,
    total_tokens: int = 0,
) -> int:
    """Insert an ``agent_runs`` row and return its id."""
    result = await conn.execute(
        agent_runs.insert().values(
            agent_role="plumber",
            trigger_type=trigger_type,
            model_used=model_used,
            token_usage=float(total_tokens),
            timestamp=datetime.now(UTC),
        ).returning(agent_runs.c.id)
    )
    return result.scalar_one()


# ──────────────────────────────────────────────────────────────────────────
# Watch / unwatch
# ──────────────────────────────────────────────────────────────────────────

async def _latest_watchlist_row(
    conn: AsyncConnection, market_id: str
) -> dict[str, Any] | None:
    """Return the latest watchlist row for a market, or None."""
    result = await conn.execute(
        watchlist.select()
        .where(watchlist.c.market_id == market_id)
        .order_by(watchlist.c.id.desc())
        .limit(1)
    )
    row = result.first()
    return dict(row._mapping) if row else None


async def _latest_threshold_row(
    conn: AsyncConnection, market_id: str
) -> dict[str, Any] | None:
    """Return the current live threshold for a market, or None."""
    result = await conn.execute(
        thresholds.select()
        .where(
            thresholds.c.target_type == "market",
            thresholds.c.target_id == market_id,
        )
        .order_by(thresholds.c.id.desc())
        .limit(1)
    )
    row = result.first()
    return dict(row._mapping) if row else None


async def apply_watch(
    conn: AsyncConnection,
    *,
    agent_run_id: int,
    decision: PlumberWatchDecision,
    market_id: str,
    guardrails=None,
) -> int | None:
    """
    Apply a ``watch`` decision: create plumber_action, insert watchlist row,
    upsert threshold.  Returns the ``plumber_actions.id`` or ``None`` for
    non-watch decisions (reject/defer are logged but not applied).

    Deduplication: if the market is already actively watched, skips the
    watchlist/threshold write and logs (still records the plumber_action for
    audit).  Prevents duplicate status=true rows on re-runs.

    Caller must verify ``decision.action == "watch"`` before calling if they
    want the side effects — this function handles all three actions:
      - watch:   full write chain (action + watchlist + threshold)
      - reject:  plumber_action only (permanent skip record)
      - defer:   plumber_action only (retry-later record)
    """
    before = _json_safe(await _latest_watchlist_row(conn, market_id))

    # --- Dedup: skip if already actively watched ---
    already_watched = before is not None and before.get("status") is True
    if already_watched and decision.action == "watch":
        logger.info(
            "Plumber re-watched already-watched market %s: skipping write, %s",
            market_id, decision.reasoning,
        )

    # --- Guardrail: watchlist capacity cap ---
    cap_ok = True
    if guardrails is not None and decision.action == "watch" and not already_watched:
        cap_ok = await guardrails.watchlist_space_available(conn)
        if not cap_ok:
            logger.warning(
                "Plumber wanted to watch market %s but watchlist cap reached — deferring",
                market_id,
            )

    # Determine what actually gets applied (for audit + action_type).
    effective_action = decision.action
    if decision.action == "watch" and already_watched:
        effective_action = "watchlist_noop"
    elif decision.action == "watch" and not cap_ok:
        effective_action = "watchlist_deferred"

    # --- plumber_actions row (before/after snapshots) ---
    after_state: dict[str, Any] = {
        "action": effective_action,
        "requested_action": decision.action,
        "confidence": decision.confidence,
        "threshold": decision.initial_data_similarity_threshold,
        "reasoning": decision.reasoning,
    }
    result = await conn.execute(
        plumber_actions.insert().values(
            agent_run_id=agent_run_id,
            action_type=(
                "watchlist_add" if effective_action == "watch"
                else "watchlist_review"
            ),
            target_type="market",
            target_id=market_id,
            before_state=before,
            after_state=after_state,
            rationale=decision.reasoning,
        ).returning(plumber_actions.c.id)
    )
    action_id = result.scalar_one()

    # Only insert watchlist + threshold for a genuine new watch.
    will_apply = effective_action == "watch"
    if not will_apply:
        logger.info(
            "Plumber %s market %s: %s",
            effective_action, market_id, decision.reasoning,
        )
        return action_id

    # --- watchlist row (frozen snapshot) ---
    market_row = (
        await conn.execute(markets.select().where(markets.c.id == market_id))
    ).first()
    m = market_row._mapping if market_row else {}

    await conn.execute(
        watchlist.insert().values(
            market_id=market_id,
            status=True,
            action_id=action_id,
            volume_24h=m.get("volume_24h"),
            liquidity=m.get("liquidity"),
            data_similarity_threshold=decision.initial_data_similarity_threshold,
        )
    )

    # --- thresholds row (live, mutable) ---
    await _upsert_market_threshold(
        conn,
        market_id=market_id,
        value=decision.initial_data_similarity_threshold,
        action_id=action_id,
    )

    logger.info(
        "Plumber watched market %s (threshold=%.2f)",
        market_id, decision.initial_data_similarity_threshold,
    )
    return action_id


# ──────────────────────────────────────────────────────────────────────────
# Subscription inactivity sweep (sub_discovery)
# ──────────────────────────────────────────────────────────────────────────

async def update_subscription_status(
    conn: AsyncConnection,
    *,
    channel_name: str,
    status: str,
) -> None:
    """
    Set a subscription's status (active/inactive).  Used by the
    sub_discovery inactivity sweep — no agent_run or plumber_action row
    because this is a deterministic operational check, not an agent
    decision.
    """
    await conn.execute(
        subscriptions.update()
        .where(subscriptions.c.channel_name == channel_name)
        .values(status=status, last_synced_at=datetime.now(UTC))
    )
    logger.info("Subscription %s marked %s", channel_name, status)


async def apply_unwatch(
    conn: AsyncConnection,
    *,
    agent_run_id: int,
    market_id: str,
    reasoning: str,
) -> int:
    """Insert a deactivate watchlist row + plumber_action."""
    before = _json_safe(await _latest_watchlist_row(conn, market_id))

    result = await conn.execute(
        plumber_actions.insert().values(
            agent_run_id=agent_run_id,
            action_type="watchlist_remove",
            target_type="market",
            target_id=market_id,
            before_state=before,
            after_state={"status": "deactivated"},
            rationale=reasoning,
        ).returning(plumber_actions.c.id)
    )
    action_id = result.scalar_one()

    m = (
        await conn.execute(markets.select().where(markets.c.id == market_id))
    ).first()
    mapping = m._mapping if m else {}

    await conn.execute(
        watchlist.insert().values(
            market_id=market_id,
            status=False,
            action_id=action_id,
            volume_24h=mapping.get("volume_24h"),
            liquidity=mapping.get("liquidity"),
        )
    )
    logger.info("Plumber unwatched market %s: %s", market_id, reasoning)
    return action_id


# ──────────────────────────────────────────────────────────────────────────
# Threshold tuning
# ──────────────────────────────────────────────────────────────────────────

async def apply_threshold_tune(
    conn: AsyncConnection,
    *,
    agent_run_id: int,
    adjustment: PlumberThresholdAdjustment,
    market_id: str,
) -> int | None:
    """
    Apply a threshold adjustment.  For ``unwatch`` action, delegates to
    ``apply_unwatch``.  Returns ``plumber_actions.id``.
    """
    if adjustment.action == "unwatch":
        return await apply_unwatch(
            conn,
            agent_run_id=agent_run_id,
            market_id=market_id,
            reasoning=adjustment.reasoning,
        )

    before = _json_safe(await _latest_threshold_row(conn, market_id))

    result = await conn.execute(
        plumber_actions.insert().values(
            agent_run_id=agent_run_id,
            action_type="threshold_tune",
            target_type="market",
            target_id=market_id,
            before_state=before,
            after_state={
                "action": adjustment.action,
                "proposed_value": adjustment.proposed_value,
                "reasoning": adjustment.reasoning,
            },
            rationale=adjustment.reasoning,
        ).returning(plumber_actions.c.id)
    )
    action_id = result.scalar_one()

    if adjustment.action == "no_change":
        logger.debug("Plumber: no threshold change for market %s", market_id)
        return action_id

    await _upsert_market_threshold(
        conn,
        market_id=market_id,
        value=adjustment.proposed_value,
        action_id=action_id,
    )
    logger.info(
        "Plumber %s market %s → %.2f",
        adjustment.action, market_id, adjustment.proposed_value,
    )
    return action_id


async def _upsert_market_threshold(
    conn: AsyncConnection,
    *,
    market_id: str,
    value: float,
    action_id: int,
) -> None:
    """Upsert the live threshold row for a market."""
    now = datetime.now(UTC)
    stmt = pg_insert(thresholds).values(
        target_type="market",
        target_id=market_id,
        threshold_value=value,
        direction="above",
        last_modified_by=action_id,
        last_modified_at=now,
    )
    stmt = stmt.on_conflict_do_update(
        index_elements=[thresholds.c.target_type, thresholds.c.target_id],
        set_={
            "threshold_value": stmt.excluded.threshold_value,
            "last_modified_by": action_id,
            "last_modified_at": now,
        },
    )
    await conn.execute(stmt)


# ──────────────────────────────────────────────────────────────────────────
# Channel provisioning
# ──────────────────────────────────────────────────────────────────────────

async def apply_channel_decision(
    conn: AsyncConnection,
    *,
    agent_run_id: int,
    decision: PlumberChannelDecision,
    channel_name: str,
    guardrails=None,
) -> int:
    """
    Record a channel provisioning decision + update subscription tags.

    Guardrail: if ``guardrails`` is provided and the daily channel-creation
    cap is reached, a ``provision`` decision is downgraded to ``skip``
    before any side effects.  The original intent is preserved in the
    audit row's ``after_state.requested_action``.
    """
    sub_row = (
        await conn.execute(
            subscriptions.select().where(subscriptions.c.channel_name == channel_name)
        )
    ).first()
    before = _json_safe(dict(sub_row._mapping) if sub_row else None)

    # --- Guardrail: daily channel-creation cap ---
    requested_action = decision.action
    if (
        guardrails is not None
        and decision.action == "provision"
        and not await guardrails.channel_creation_allowed(conn)
    ):
        logger.warning(
            "Plumber wanted to provision channel %s but daily cap reached — downgrading to skip",
            channel_name,
        )
        decision = PlumberChannelDecision(
            action="skip",
            matched_tag_ids=[],
            reasoning="guardrail cap reached",
        )

    result = await conn.execute(
        plumber_actions.insert().values(
            agent_run_id=agent_run_id,
            action_type=(
                "subscription_create" if decision.action == "provision"
                else "subscription_review"
            ),
            target_type="subscription",
            target_id=channel_name,
            before_state=before,
            after_state={
                "action": decision.action,
                "requested_action": requested_action,
                "matched_tag_ids": decision.matched_tag_ids,
                "reasoning": decision.reasoning,
            },
            rationale=decision.reasoning,
        ).returning(plumber_actions.c.id)
    )
    action_id = result.scalar_one()

    if decision.action == "provision" and decision.matched_tag_ids:
        tag_ids = [int(t) for t in decision.matched_tag_ids]
        if sub_row:
            await conn.execute(
                subscriptions.update()
                .where(subscriptions.c.channel_name == channel_name)
                .values(tag_ids=tag_ids, last_synced_at=datetime.now(UTC))
            )
        else:
            await conn.execute(
                subscriptions.insert().values(
                    channel_name=channel_name,
                    status="active",
                    created_by=f"agent_run:{agent_run_id}",
                    tag_ids=tag_ids,
                    last_synced_at=datetime.now(UTC),
                )
            )
        logger.info(
            "Plumber provisioned channel %s with tags %s",
            channel_name, tag_ids,
        )
    else:
        logger.info(
            "Plumber skipped channel %s: %s", channel_name, decision.reasoning
        )

    return action_id
