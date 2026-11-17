"""
Deterministic guardrails for Plumber actions (dec-003/idea-001).

NOT a peer in the call graph — a hook called inline wherever a Plumber
mutation is about to happen.  Caps reset daily (midnight UTC), tracked via
``plumber_actions`` rows (today's count vs config limit).

All methods are async because they query the DB to check current counts.
"""

from __future__ import annotations

import logging
from datetime import UTC, date, datetime

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncConnection

from src.config.config import settings
from src.storage.models import plumber_actions, watchlist

logger = logging.getLogger("polybot.services.guardrails")


class GuardrailsService:
    """
    Stateless-ish cap enforcer.  Constructed once, called inline by
    PlumberAgent methods post-LLM to gate the proposed action.
    """

    def __init__(
        self,
        max_new_channels_per_day: int = settings.plumber.max_new_channels_per_day,
        max_channel_modifications_per_day: int = settings.plumber.max_channel_modifications_per_day,
        watchlist_max_active_markets: int = settings.markets.watchlist_max_active_markets,
    ):
        self._max_channels = max_new_channels_per_day
        self._max_channel_mods = max_channel_modifications_per_day
        self._max_watchlist = watchlist_max_active_markets

    async def _count_today(self, conn: AsyncConnection, action_type: str) -> int:
        """Count plumber_actions of a given type created since midnight UTC."""
        today_start = datetime.combine(
            datetime.now(UTC).date(), datetime.min.time(), tzinfo=UTC,
        )
        result = await conn.execute(
            select(func.count()).select_from(plumber_actions).where(
                plumber_actions.c.action_type == action_type,
                plumber_actions.c.timestamp >= today_start,
            )
        )
        return result.scalar() or 0

    async def channel_creation_allowed(self, conn: AsyncConnection) -> bool:
        used = await self._count_today(conn, "subscription_create")
        allowed = used < self._max_channels
        if not allowed:
            logger.warning(
                "Guardrail: channel creation cap reached (%d/%d)",
                used, self._max_channels,
            )
        return allowed

    async def channel_modification_allowed(self, conn: AsyncConnection) -> bool:
        used = await self._count_today(conn, "subscription_modify")
        allowed = used < self._max_channel_mods
        if not allowed:
            logger.warning(
                "Guardrail: channel modification cap reached (%d/%d)",
                used, self._max_channel_mods,
            )
        return allowed

    async def watchlist_space_available(self, conn: AsyncConnection) -> bool:
        """
        Checks whether the number of currently-active watchlist entries is
        below the cap.  "Active" = latest row per market_id has status=true.
        """
        # Latest status per market_id via DISTINCT ON.
        latest = (
            select(
                watchlist.c.market_id,
                watchlist.c.status,
            )
            .distinct(watchlist.c.market_id)
            .order_by(watchlist.c.market_id, watchlist.c.id.desc())
        ).subquery()

        result = await conn.execute(
            select(func.count()).select_from(latest).where(latest.c.status.is_(True))
        )
        active = result.scalar() or 0
        allowed = active < self._max_watchlist
        if not allowed:
            logger.warning(
                "Guardrail: watchlist full (%d/%d)",
                active, self._max_watchlist,
            )
        return allowed
