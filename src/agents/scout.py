# agents/scout.py
"""
Scout tier — self-hosted (Qwen), same inference server as Clerk/Annotator.
Trigger: per market that passes the deterministic gates in MarketSettings,
         during the market_sync sweep or on a websocket new-market event.
Lifecycle: stateless, call-and-die (dec-003).

Screens a market candidate and writes the verdict back to the ``markets``
table screening columns (screen_relevance_score, screen_confidence,
screen_flagged_reasons, screened_at).  Does NOT touch the watchlist —
that is the Plumber's job (dec-003).
"""

import logging
from datetime import UTC, datetime

from atomic_agents.context.system_prompt_generator import SystemPromptGenerator

from src.agents.contracts import ScoutInput, ScoutOutput
from src.dto.market_candidate import MarketCandidate
from src.agents.models.qwen import QwenClient
from src.services.market_service import passes_gates

logger = logging.getLogger("polybot.agents.scout")


# --- Translation: DB/domain shape -> narrow prompt-facing contract ---
def to_scout_input(
    market: MarketCandidate,
    active_watch_tag_ids: list[str],
) -> ScoutInput:
    """
    Slices MarketCandidate down to only what Scout's prompt needs.
    Explicit translation, not a 1:1 dump of the DB row (dec-006 principle).
    """
    return ScoutInput(
        market_id=market.id,
        question=market.question or "",
        tag_ids=market.tag_ids,
        liquidity=market.liquidity or 0.0,
        volume_24h=market.volume_24h or 0.0,
        age_days=market.age_days or 0.0,
        resolved=market.resolved,
        active_watch_tag_ids=active_watch_tag_ids,
    )


# --- Translation: agent output -> DB column dict ---
def to_screening_update(output: ScoutOutput) -> dict:
    """
    Flattens ScoutOutput into the column dict written back to the
    markets row.
    """
    return {
        "screen_relevance_score": output.screen_relevance_score,
        "screen_confidence": output.screen_confidence,
        "screen_flagged_reasons": output.screen_flagged_reasons,
        "screened_at": datetime.now(UTC),
    }


class ScoutAgent:
    """
    Thinking-only: prompt construction, deterministic pre-filtering,
    and the LLM call for borderline/novelty judgment. No client
    construction, no schema definitions — both injected or imported.
    """

    def __init__(self, client: QwenClient):
        self.client = client
        self._prompt_generator = SystemPromptGenerator(
            background=[
                "You are Scout, a market-discovery screener for a prediction-market trading bot.",
                "You evaluate whether a market is worth tracking based on its question,",
                "liquidity, volume, age, and topic novelty.",
            ],
            steps=[
                "Read the market question and its tags.",
                "Compare the market's tags against the active watchlist tags.",
                "Consider liquidity, volume, and age as engagement signals.",
                "Identify whether this represents a novel topic or overlaps existing coverage.",
            ],
            output_instructions=[
                "score from 0.0 (ignore) to 1.0 (strong candidate for the watchlist).",
                "confidence reflects how sure you are of the score, not the score itself.",
                "screen_flagged_reasons: short tags like 'novel_topic_no_history',",
                "  'high_similarity_to_active_watch', 'low_liquidity', 'stale_market'.",
                "rationale must be one short sentence.",
            ],
        )

    def _passes_gates(self, market: MarketCandidate) -> tuple[bool, list[str]]:
        """
        Deterministic pre-filter — delegates to the shared gate logic in
        market_service.py so the sync jobs and Scout always agree on what
        "passes" (dec-003/dec-005: code decides WHEN, agent decides WHAT).
        """
        return passes_gates(
            liquidity=market.liquidity,
            volume_24h=market.volume_24h,
            age_days=market.age_days,
            resolved=market.resolved,
        )

    async def run(
        self,
        market: MarketCandidate,
        active_watch_tag_ids: list[str],
    ) -> ScoutOutput | None:
        # --- Deterministic gate (never calls the LLM if it fails) ---
        passed, gate_reasons = self._passes_gates(market)
        if not passed:
            logger.debug(
                "Scout: market %s failed gates: %s", market.id, gate_reasons
            )
            return ScoutOutput(
                market_id=market.id,
                screen_relevance_score=0.0,
                screen_confidence=1.0,
                screen_flagged_reasons=gate_reasons,
                rationale="Rejected by deterministic gates.",
            )

        # --- LLM call for markets that pass the gate ---
        scout_input = to_scout_input(market, active_watch_tag_ids)

        result = await self.client.evaluate_contract(
            system_prompt=self._prompt_generator.generate_prompt(),
            user_prompt=scout_input.model_dump_json(),
            response_model=ScoutOutput,
        )

        if result is None:
            logger.warning(f"Scout inference failed/empty for market_id={market.id}")
            return None

        return result
