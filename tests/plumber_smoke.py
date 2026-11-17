"""Live smoke test: MinimaxClient + PlumberAgent decide_watch against real API.

Usage:
    PYTHONPATH=. .venv/bin/python tests/plumber_smoke.py

Requires MINIMAX_API_KEY in .env.
"""
import asyncio
import logging

from src.agents.plumber import PlumberAgent
from src.agents.models.minimax import MinimaxClient
from src.services.guardrails import GuardrailsService
from src.agents.contracts import PlumberWatchInput

logging.basicConfig(level=logging.INFO)


async def main():
    client = MinimaxClient()
    guardrails = GuardrailsService()
    agent = PlumberAgent(client=client, guardrails=guardrails)

    inp = PlumberWatchInput(
        market_id="test-market-123",
        question="Will the US federal funds rate be cut by July 2026?",
        tag_ids=["42", "17"],
        liquidity=25000.0,
        volume_24h=80000.0,
        scout_relevance_score=0.78,
        scout_flagged_reasons=["novel_topic_no_history"],
        current_watchlist_summary="No markets currently watched.",
    )

    result = await agent.decide_watch(inp)
    print("=== decide_watch result ===")
    print(f"action: {result.action}")
    print(f"confidence: {result.confidence}")
    print(f"initial_threshold: {result.initial_data_similarity_threshold}")
    print(f"reasoning: {result.reasoning}")


if __name__ == "__main__":
    asyncio.run(main())
