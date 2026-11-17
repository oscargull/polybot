# agents/clerk.py
"""
Clerk tier — self-hosted (Qwen), same inference server as Scout.
Trigger: per data item, when the orchestrator's tag-first pre-filter
(idea-002) finds at least one tag overlap with active watchlist markets.
Lifecycle: stateless, call-and-die (dec-003).

Scores an ingested item's relevance to the currently-watchlisted markets
that share its tags.  Output maps to the ``data_item_market_scores`` table.
"""

import logging

from atomic_agents.context.system_prompt_generator import SystemPromptGenerator

from src.agents.contracts import ClerkInput, ClerkOutput, MarketCandidate
from src.dto.data_item import DataItem
from src.agents.models.qwen import QwenClient

logger = logging.getLogger("polybot.agents.clerk")


# --- Translation: DB/domain shape -> narrow prompt-facing contract ---
def to_clerk_input(item: DataItem, candidate_markets: list[MarketCandidate]) -> ClerkInput:
    """
    Slices DataItem down to only what Clerk's prompt needs.
    Explicit translation, not a 1:1 dump of the DB row (dec-006 principle,
    applied here to agent I/O rather than storage).
    """
    return ClerkInput(
        dataitem_id=item.id,
        content=item.content,
        author=item.author,
        source=item.source,
        author_followers=item.author_followers,
        author_account_age_days=item.author_account_age_days,
        engagement_score=item.engagement_score,
        candidate_markets=candidate_markets,
    )


# --- Translation: agent output -> relational DB rows ---
def to_db_rows(output: ClerkOutput) -> list[dict]:
    """
    Unpacks the single nested-list agent response into N flat rows
    matching the relational data_item_market_scores table.
    """
    return [
        {
            "dataitem_id": output.dataitem_id,
            "market_id": match.market_id,
            "score": match.score,
            "rationale": match.rationale,
            "matched_tag_ids": [int(t) for t in match.matched_tag_ids],
        }
        for match in output.matches
    ]


class ClerkAgent:
    """
    Thinking-only: prompt construction, contract selection, escalation
    logic. No client construction, no schema definitions — both injected
    or imported.
    """

    def __init__(self, client: QwenClient, ambiguity_threshold: float = 0.4):
        self.client = client
        self.ambiguity_threshold = ambiguity_threshold

        self._prompt_generator = SystemPromptGenerator(
            background=[
                "You are Clerk, a market-relevance classifier for a prediction-market trading bot.",
                "You score how relevant a piece of scraped content is to currently watched markets.",
            ],
            steps=[
                "Read the item content and author signal fields.",
                "Compare against the candidate_markets list — each has a market_id, question, and shared_tag_ids.",
                "Score each plausible match from 0.0 (irrelevant) to 1.0 (certain match).",
                "Only include markets you have some basis to score — omit clear non-matches.",
            ],
            output_instructions=[
                "Return zero or more matches; market_id must come from candidate_markets only — never fabricate.",
                "rationale must be one short sentence, not a restatement of the content.",
            ],
        )

    async def run(self, item: DataItem, candidate_markets: list[MarketCandidate]) -> ClerkOutput | None:
        clerk_input = to_clerk_input(item, candidate_markets)

        result = await self.client.evaluate_contract(
            system_prompt=self._prompt_generator.generate_prompt(),
            user_prompt=clerk_input.model_dump_json(),
            response_model=ClerkOutput,
        )

        if result is None:
            logger.warning(f"Clerk inference failed/empty for dataitem_id={item.id}")
            return None

        # Ambiguity escalation hook (idea-001): if best match is borderline,
        # this is where you'd flag for Broker/LLM escalation instead of
        # trusting Clerk's own score blindly. Stubbed for now.
        if result.matches and max(m.score for m in result.matches) < self.ambiguity_threshold:
            logger.info(f"Clerk: low-confidence result for {item.id}, consider escalation")

        return result
