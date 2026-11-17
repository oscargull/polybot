"""
Subscription discovery scan (dec-003 sweep tier, counterpart to market_watch).

Periodically scans Valkey for scraper channels matching the stream prefix,
provisions new ones via Plumber's decide_channel (tag matching), and
marks stale subscriptions inactive based on stream inactivity.

This is a deterministic job — no AgentRun row for the scan itself.  Only
the per-channel Plumber LLM calls (for genuinely new channels needing tag
matching) create agent_runs/plumber_actions, via the existing service
layer write chain.

Run::

    uv run python -m src.monitor.sub_discovery
"""

from __future__ import annotations

import asyncio
import logging
from datetime import UTC, datetime
from typing import Any

import json

import redis.asyncio as aioredis
from sqlalchemy import select

from src.agents.contracts import CandidateTag, PlumberChannelInput
from src.agents.models.minimax import MinimaxClient
from src.agents.plumber import PlumberAgent
from src.config.config import settings
from src.services.guardrails import GuardrailsService
from src.services.plumber_service import (
    apply_channel_decision,
    create_agent_run,
    update_subscription_status,
)
from src.storage.db import get_session_factory
from src.storage.models import subscriptions, tags

logger = logging.getLogger("polybot.monitor.sub_discovery")


def _bare_channel_name(full_key: str, prefix: str) -> str:
    """Strip the stream prefix to get the bare channel name.

    e.g. 'social_feed:sub:iran_nuclear_deal' with prefix 'social_feed:sub'
         → 'iran_nuclear_deal'
    """
    # prefix is e.g. 'social_feed:sub'; the full key is prefix + ':' + channel
    stripped = full_key
    if stripped.startswith(prefix + ":"):
        stripped = stripped[len(prefix) + 1 :]
    return stripped


def _parse_stream_id_age(stream_id: str) -> float | None:
    """Extract epoch-millis from a Valkey stream ID ('<millis>-<seq>').

    Returns age in seconds relative to now, or None if unparseable.
    """
    try:
        millis_str = stream_id.split("-", 1)[0]
        millis = int(millis_str)
        return (datetime.now(UTC).timestamp() * 1000 - millis) / 1000.0
    except (ValueError, IndexError):
        return None


async def _scan_valkey_channels(redis: aioredis.Redis, prefix: str) -> list[str]:
    """List all stream keys matching '{prefix}:*'."""
    pattern = f"{prefix}:*"
    keys: list[str] = []
    async for key in redis.scan_iter(match=pattern, count=100):
        # Only include stream-type keys (scan_iter returns all key types).
        key_type = await redis.type(key)
        if key_type == "stream":
            keys.append(key)
    return keys


async def _fetch_sample_content(
    redis: aioredis.Redis,
    stream_key: str,
    count: int,
) -> list[str]:
    """Fetch the most recent N content strings from a stream."""
    # XREVRANGE returns newest-first; + is max, - is min.
    entries = await redis.xrevrange(stream_key, max="+", min="-", count=count)
    samples: list[str] = []
    for _msg_id, data in entries:
        # Scraper publishes the payload as a JSON string under the 'data' key.
        raw = data.get("data") or data.get("content")
        if not raw:
            continue
        if isinstance(raw, str) and raw.startswith("{"):
            try:
                parsed = json.loads(raw)
                content = parsed.get("content")
            except (json.JSONDecodeError, TypeError):
                content = raw
        else:
            content = raw
        if content:
            samples.append(content)
    return samples


async def _check_stream_age(
    redis: aioredis.Redis,
    stream_key: str,
) -> float | None:
    """Return the age in seconds of the latest entry in a stream, or None."""
    try:
        info = await redis.xinfo_stream(stream_key)
    except aioredis.ResponseError:
        return None
    last_id = info.get("last-generated-id")
    if not last_id:
        return None
    return _parse_stream_id_age(str(last_id))


async def _load_candidate_tags(conn) -> list[CandidateTag]:
    """Load all tags from the DB as CandidateTag objects for the LLM."""
    result = await conn.execute(select(tags.c.id, tags.c.slug, tags.c.label))
    return [
        CandidateTag(
            id=str(row.id),
            slug=row.slug or "",
            label=row.label or "",
        )
        for row in result.fetchall()
    ]


async def _process_new_channel(
    conn,
    *,
    channel_name: str,
    stream_key: str,
    sample_content: list[str],
    candidate_tags: list[CandidateTag],
    plumber: PlumberAgent,
    guardrails: GuardrailsService,
) -> None:
    """Provision a new channel via Plumber decide_channel + apply_channel_decision."""
    if not sample_content:
        logger.warning(
            "Channel %s has no content entries — skipping (will retry next scan)",
            channel_name,
        )
        return

    inp = PlumberChannelInput(
        channel_name=channel_name,
        sample_content=sample_content,
        candidate_tags=candidate_tags,
    )

    decision = await plumber.decide_channel(inp)
    if decision is None:
        logger.warning("Plumber decide_channel failed for %s", channel_name)
        return

    run_id = await create_agent_run(
        conn,
        trigger_type="scheduled",
        model_used=settings.minimax.model,
    )

    await apply_channel_decision(
        conn,
        agent_run_id=run_id,
        decision=decision,
        channel_name=channel_name,
        guardrails=guardrails,
    )
    logger.info(
        "Provisioned channel %s: action=%s tags=%s",
        channel_name, decision.action, decision.matched_tag_ids,
    )


async def _check_existing_channel(
    conn,
    *,
    channel_name: str,
    stream_key: str,
    redis: aioredis.Redis,
    inactivity_threshold_hours: int,
) -> None:
    """Check an existing subscription's stream for inactivity."""
    row = (
        await conn.execute(
            subscriptions.select().where(subscriptions.c.channel_name == channel_name)
        )
    ).first()
    if not row:
        return  # DB row was deleted; nothing to update.

    if row._mapping.get("status") != "active":
        return  # Already inactive; no point re-checking.

    age_seconds = await _check_stream_age(redis, stream_key)
    if age_seconds is None:
        logger.debug("Cannot determine stream age for %s, skipping", channel_name)
        return

    threshold_seconds = inactivity_threshold_hours * 3600
    if age_seconds > threshold_seconds:
        logger.info(
            "Channel %s inactive (last entry %.1f hours ago, threshold=%dh) — marking inactive",
            channel_name,
            age_seconds / 3600,
            inactivity_threshold_hours,
        )
        await update_subscription_status(conn, channel_name=channel_name, status="inactive")


async def run_sub_discovery(
    *,
    plumber: PlumberAgent | None = None,
    redis_client: aioredis.Redis | None = None,
) -> None:
    """
    Main discovery scan.  Scans Valkey for channels, provisions new ones
    via Plumber, and marks stale subscriptions inactive.

    ``plumber`` and ``redis_client`` are injectable for testing; in
    production they default to a live MinimaxClient-backed Plumber and a
    Redis client built from settings.valkey.
    """
    prefix = settings.valkey.stream_prefix
    own_redis = redis_client is None
    redis = redis_client or aioredis.from_url(
        settings.valkey.url, decode_responses=True, socket_timeout=5,
    )

    guardrails = GuardrailsService()
    if plumber is None:
        plumber = PlumberAgent(client=MinimaxClient(), guardrails=guardrails)

    session_factory = get_session_factory()

    new_count = 0
    existing_count = 0
    inactive_count = 0

    try:
        # --- SCAN: discover all stream keys in Valkey ---
        channel_keys = await _scan_valkey_channels(redis, prefix)
        logger.info("Sub discovery: found %d streams in Valkey", len(channel_keys))

        # Load candidate tags once — same set for all channels in this scan.
        async with session_factory() as session:
            async with session.begin():
                conn = await session.connection()
                candidate_tags = await _load_candidate_tags(conn)

                for full_key in channel_keys:
                    channel_name = _bare_channel_name(full_key, prefix)
                    stream_key = settings.valkey.stream_key(channel_name)

                    try:
                        async with conn.begin_nested():
                            # Check if subscription already exists in DB.
                            existing = (
                                await conn.execute(
                                    subscriptions.select().where(
                                        subscriptions.c.channel_name == channel_name
                                    )
                                )
                            ).first()

                            if existing:
                                existing_count += 1
                                await _check_existing_channel(
                                    conn,
                                    channel_name=channel_name,
                                    stream_key=stream_key,
                                    redis=redis,
                                    inactivity_threshold_hours=(
                                        settings.discovery.inactivity_threshold_hours
                                    ),
                                )
                            else:
                                # New channel — fetch sample content and provision.
                                samples = await _fetch_sample_content(
                                    redis,
                                    stream_key,
                                    settings.discovery.sample_content_count,
                                )
                                await _process_new_channel(
                                    conn,
                                    channel_name=channel_name,
                                    stream_key=stream_key,
                                    sample_content=samples,
                                    candidate_tags=candidate_tags,
                                    plumber=plumber,
                                    guardrails=guardrails,
                                )
                                new_count += 1
                    except Exception:
                        logger.exception(
                            "Error processing channel %s", channel_name,
                        )

        logger.info(
            "Sub discovery complete: %d new, %d existing checked, %d streams total",
            new_count, existing_count, len(channel_keys),
        )
    finally:
        if own_redis:
            await redis.aclose()


async def _main() -> None:
    """CLI entry point."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(name)s %(levelname)s %(message)s",
    )
    await run_sub_discovery()


if __name__ == "__main__":
    asyncio.run(_main())
