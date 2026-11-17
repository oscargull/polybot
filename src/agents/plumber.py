"""
Plumber tier — cloud (MiniMax M3), paid per token.
Trigger: invoked by the orchestrator for one of three task types:
    1. decide_watch    — after Scout screens a market, decide watch/reject/defer.
    2. decide_channel  — after sub_discovery finds a new channel, match tags.
    3. review_threshold — periodic optimization on watched markets.
Lifecycle: stateless, call-and-die (dec-003).

One agent, several distinct task types.  Code decides WHEN and WHICH task —
Plumber only decides WHAT.  Each task gets its own contract pair and prompt,
sharing one MiniMaxClient.  Guardrails are inline hooks checked after the
LLM call, not a peer in the call graph.

Output is persisted via plumber_service (agent_runs → plumber_actions →
watchlist/thresholds), not here.
"""

from __future__ import annotations

import logging

from atomic_agents.context.system_prompt_generator import SystemPromptGenerator

from src.agents.contracts import (
    PlumberChannelDecision,
    PlumberChannelInput,
    PlumberThresholdAdjustment,
    PlumberThresholdInput,
    PlumberWatchDecision,
    PlumberWatchInput,
)
from src.agents.models.minimax import MinimaxClient
from src.services.guardrails import GuardrailsService

logger = logging.getLogger("polybot.agents.plumber")


class PlumberAgent:
    """
    One class, three task methods, shared client/guardrails.  Each method
    builds its own prompt, calls the model, and applies the inline guardrail
    check post-LLM before returning the decision.
    """

    def __init__(self, client: MinimaxClient, guardrails: GuardrailsService):
        self.client = client
        self.guardrails = guardrails

        self._watch_prompt = SystemPromptGenerator(
            background=[
                "You are Plumber, the watchlist manager for a prediction-market trading bot.",
                "You decide which screened markets are worth actively monitoring.",
                "You also set the initial data-similarity threshold for each watched market —",
                "the minimum relevance score an incoming data item must have to count as signal.",
            ],
            steps=[
                "Read the market question, tags, liquidity, and Scout's screening verdict.",
                "Check the current watchlist summary for redundancy or overlap.",
                "Decide: watch (start monitoring), reject (permanently ignore), or defer (revisit later).",
                "If watching, propose a data_similarity_threshold (0.0–1.0): lower for fast-moving topics",
                "  that need broad signal capture, higher for narrow/specific markets.",
            ],
            output_instructions=[
                "action must be exactly one of: watch, reject, defer.",
                "initial_data_similarity_threshold is required even if action is reject/defer (use a default).",
                "reasoning must be one short sentence.",
                "confidence reflects your certainty in the decision, not the score.",
            ],
        )

        self._channel_prompt = SystemPromptGenerator(
            background=[
                "You are Plumber, responsible for matching scraped data channels to market tags.",
                "A new data feed channel was discovered. Decide if it's worth provisioning",
                "and which existing tags it matches.",
            ],
            steps=[
                "Read the channel name and sample content to understand the topic.",
                "Compare against the candidate_tags list — each tag has an id, label, and slug.",
                "Match the channel's topic to all semantically relevant tags.",
                "Decide: provision (assign tags + activate) or skip (ignore this channel).",
            ],
            output_instructions=[
                "action must be exactly one of: provision, skip.",
                "matched_tag_ids must reference ids from candidate_tags only — never fabricate.",
                "Include all relevant tags, not just the most obvious one (e.g. an Iran-war channel",
                "  may match 'Iran', 'Strait of Hormuz', 'Nuclear', 'Oil', etc.).",
                "reasoning must be one short sentence.",
            ],
        )

        self._threshold_prompt = SystemPromptGenerator(
            background=[
                "You are Plumber, tuning per-market thresholds based on performance analytics.",
                "You review a watched market's recent Clerk scores and trade outcomes, then",
                "adjust the data_similarity_threshold: raise to filter noise, lower to capture more signal.",
            ],
            steps=[
                "Read the current threshold and the recent score/trade summaries.",
                "If too much noise passes, raise the threshold.",
                "If real signals are being missed, lower it.",
                "If the market is no longer worth monitoring, unwatch it.",
            ],
            output_instructions=[
                "action must be exactly one of: raise_threshold, lower_threshold, no_change, unwatch.",
                "proposed_value is the new threshold (0.0–1.0); echo current for no_change, ignore for unwatch.",
                "reasoning must be one short sentence.",
            ],
        )

    # ──────────────────────────────────────────────────────
    # Task 1: Watch / reject / defer
    # ──────────────────────────────────────────────────────

    async def decide_watch(
        self, inp: PlumberWatchInput
    ) -> PlumberWatchDecision | None:
        result = await self.client.evaluate_contract(
            system_prompt=self._watch_prompt.generate_prompt(),
            user_prompt=inp.model_dump_json(),
            response_model=PlumberWatchDecision,
        )
        if result is None:
            logger.warning("Plumber decide_watch inference failed for market %s", inp.market_id)
            return None
        return result.parsed

    # ──────────────────────────────────────────────────────
    # Task 2: Channel provisioning
    # ──────────────────────────────────────────────────────

    async def decide_channel(
        self, inp: PlumberChannelInput
    ) -> PlumberChannelDecision | None:
        """
        Pure inference: returns the LLM's channel-provisioning decision.
        Guardrail enforcement (daily cap) is deferred to the service layer's
        ``apply_channel_decision`` so it runs inside the caller's transaction.
        """
        result = await self.client.evaluate_contract(
            system_prompt=self._channel_prompt.generate_prompt(),
            user_prompt=inp.model_dump_json(),
            response_model=PlumberChannelDecision,
        )
        if result is None:
            logger.warning(
                "Plumber decide_channel inference failed for channel %s", inp.channel_name
            )
            return None

        return result.parsed

    # ──────────────────────────────────────────────────────
    # Task 3: Threshold tuning
    # ──────────────────────────────────────────────────────

    async def review_threshold(
        self, inp: PlumberThresholdInput
    ) -> PlumberThresholdAdjustment | None:
        result = await self.client.evaluate_contract(
            system_prompt=self._threshold_prompt.generate_prompt(),
            user_prompt=inp.model_dump_json(),
            response_model=PlumberThresholdAdjustment,
        )
        if result is None:
            logger.warning(
                "Plumber review_threshold inference failed for market %s", inp.market_id
            )
            return None
        return result.parsed
