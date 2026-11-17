# tools_minimax_litellm.py — real multi-turn tool-use loop against MiniMax M3.
# Tests Plumber's optimization workflow shape: model picks tools, we execute,
# feed results back, loop until the model stops calling tools.
#
# Usage: PYTHONPATH=. .venv/bin/python tests/tools_minimax_litellm.py

import asyncio
import json
import sys
import os

import litellm
from dotenv import load_dotenv

sys.path.insert(0, os.path.join(os.path.dirname(__file__)))
from tools_test import TOOLS, TOOL_DISPATCH

load_dotenv()

MAX_ROUNDS = 4


async def run():
    messages = [
        {
            "role": "system",
            "content": (
                "You are Plumber's optimizer. You may call tools to remediate "
                "underperforming markets and channels before deciding what to do. "
                "Call as many or as few tools as needed, then stop."
            ),
        },
        {
            "role": "user",
            "content": (
                "market_id=xyz has had 0 real signals in 40 items scored, "
                "threshold=0.6. channel_id=chan_9 feeding it is mostly spam. "
                "Take whatever actions you think are warranted."
            ),
        },
    ]

    for round_num in range(MAX_ROUNDS):
        response = await litellm.acompletion(
            model="minimax/MiniMax-M3",
            messages=messages,
            tools=TOOLS,
            tool_choice="auto",
            api_base="https://api.minimax.io/v1",
        )
        msg = response.choices[0].message
        print(f"--- round {round_num} ---")
        print("content:", msg.content)
        print("tool_calls:", msg.tool_calls)

        if not msg.tool_calls:
            print("FINAL (no more tool calls):", msg.content)
            print("usage:", response.usage)
            break

        messages.append(msg.model_dump())
        for call in msg.tool_calls:
            fn = TOOL_DISPATCH[call.function.name]
            args = json.loads(call.function.arguments)
            result = await fn(**args)
            messages.append({
                "role": "tool",
                "tool_call_id": call.id,
                "content": json.dumps(result),
            })
    else:
        print("Hit MAX_ROUNDS without a final answer — investigate.")


if __name__ == "__main__":
    asyncio.run(run())
