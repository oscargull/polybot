# tools_test.py — Plumber optimization tool schemas + stub executors.
# Imported by tools_minimax_litellm.py. Not a pytest test — a shared module.
from typing import Any

TOOLS = [
    {
        "type": "function",
        "function": {
            "name": "adjust_threshold",
            "description": "Change a watched market's data_similarity_threshold.",
            "parameters": {
                "type": "object",
                "properties": {
                    "market_id": {"type": "string"},
                    "new_value": {"type": "number"},
                },
                "required": ["market_id", "new_value"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "close_channel",
            "description": "Deactivate an underperforming subscription channel via control_api.",
            "parameters": {
                "type": "object",
                "properties": {
                    "channel_id": {"type": "string"},
                    "reason": {"type": "string"},
                },
                "required": ["channel_id", "reason"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "tune_channel_filters",
            "description": "Modify a channel's word filters via control_api after detecting low quality.",
            "parameters": {
                "type": "object",
                "properties": {
                    "channel_id": {"type": "string"},
                    "filter_changes": {"type": "object"},
                },
                "required": ["channel_id", "filter_changes"],
            },
        },
    },
]


async def adjust_threshold(market_id: str, new_value: float) -> dict[str, Any]:
    return {"market_id": market_id, "threshold_set": new_value, "status": "ok"}


async def close_channel(channel_id: str, reason: str) -> dict[str, Any]:
    return {"channel_id": channel_id, "closed": True, "reason": reason}


async def tune_channel_filters(channel_id: str, filter_changes: dict) -> dict[str, Any]:
    return {"channel_id": channel_id, "filters_updated": filter_changes}


TOOL_DISPATCH = {
    "adjust_threshold": adjust_threshold,
    "close_channel": close_channel,
    "tune_channel_filters": tune_channel_filters,
}
