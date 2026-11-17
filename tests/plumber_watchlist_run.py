"""
One-time manual run: Plumber decide_watch on all screened markets.

Loops over every market with screened=true, asks Plumber to decide
watch/reject/defer, and applies the decision via the full service-layer
write chain (agent_runs → plumber_actions → watchlist → thresholds).

Usage:
    PYTHONPATH=. uv run python tests/plumber_watchlist_run.py

Requires MINIMAX_API_KEY in .env.
"""

import asyncio
import logging

from sqlalchemy import select

from src.agents.contracts import PlumberWatchInput
from src.agents.models.minimax import MinimaxClient
from src.agents.plumber import PlumberAgent
from src.config.config import settings
from src.services.guardrails import GuardrailsService
from src.services.plumber_service import (
    apply_watch,
    build_watch_input,
    create_agent_run,
)
from src.storage.db import get_session_factory
from src.storage.models import markets

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s | %(message)s",
)
logger = logging.getLogger("polybot.runs.plumber_watchlist")


async def run() -> None:
    client = MinimaxClient()
    guardrails = GuardrailsService()
    plumber = PlumberAgent(client=client, guardrails=guardrails)

    session_factory = get_session_factory()

    async with session_factory() as session:
        async with session.begin():
            conn = await session.connection()

            # Fetch all markets that passed Scout screening.
            rows = (
                await conn.execute(
                    select(markets.c.id).where(markets.c.screened.is_(True))
                )
            ).fetchall()
            market_ids = [r[0] for r in rows]
            logger.info("Plumber run: %d screened markets to evaluate", len(market_ids))

            stats = {"watch": 0, "reject": 0, "defer": 0, "noop": 0, "deferred": 0, "failed": 0}

            for i, market_id in enumerate(market_ids, 1):
                # --- Build input from DB row + watchlist digest ---
                input_dict = await build_watch_input(conn, market_id=market_id)
                if input_dict is None:
                    logger.warning("Market %s vanished mid-run, skipping", market_id)
                    stats["failed"] += 1
                    continue

                inp = PlumberWatchInput(**input_dict)

                # --- Plumber LLM call ---
                decision = await plumber.decide_watch(inp)

                if decision is None:
                    logger.warning(
                        "[%d/%d] Plumber failed for market %s", i, len(market_ids), market_id
                    )
                    stats["failed"] += 1
                    continue

                # --- Audit parent row ---
                # NOTE: token_usage=0 because decide_watch returns .parsed only,
                # not the InferenceResult wrapper that carries total_tokens.
                # Fix later by having decide_watch return the full result.
                run_id = await create_agent_run(
                    conn,
                    trigger_type="manual",
                    model_used=settings.minimax.model,
                )

                # --- Apply decision (dedup + cap handled inside) ---
                action_id = await apply_watch(
                    conn,
                    agent_run_id=run_id,
                    decision=decision,
                    market_id=market_id,
                    guardrails=guardrails,
                )

                logger.info(
                    "[%d/%d] market=%s action=%s confidence=%.2f threshold=%.2f action_id=%s",
                    i, len(market_ids), market_id,
                    decision.action, decision.confidence,
                    decision.initial_data_similarity_threshold, action_id,
                )

                if decision.action == "watch":
                    stats["watch"] += 1
                elif decision.action == "reject":
                    stats["reject"] += 1
                elif decision.action == "defer":
                    stats["defer"] += 1

    logger.info("Plumber run complete: %s", stats)


if __name__ == "__main__":
    asyncio.run(run())
