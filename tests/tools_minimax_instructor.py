# tests/test_tool_use_instructor.py
import instructor
from openai import OpenAI
from pydantic import BaseModel, Field
from typing import Literal, Union
from dotenv import load_dotenv
import os

load_dotenv()

class AdjustThreshold(BaseModel):
    tool: Literal["adjust_threshold"] = "adjust_threshold"
    market_id: str
    new_value: float = Field(..., ge=0.0, le=1.0)

class CloseChannel(BaseModel):
    tool: Literal["close_channel"] = "close_channel"
    channel_id: str
    reason: str

class TuneChannelFilters(BaseModel):
    tool: Literal["tune_channel_filters"] = "tune_channel_filters"
    channel_id: str
    filter_changes: dict

# Union = "pick exactly one of these shapes" — single-shot choice, not a live loop
Action = Union[AdjustThreshold, CloseChannel, TuneChannelFilters]

def main():
    client = OpenAI(api_key=os.getenv("MINIMAX_API_KEY"), base_url="https://api.minimax.io/v1")
    patched = instructor.from_openai(client, mode=instructor.Mode.TOOLS)

    result = patched.chat.completions.create(
        model="MiniMax-M3",
        messages=[
            {"role": "system", "content": "You are Plumber's optimizer. Pick exactly one remedy for this underperforming market."},
            {"role": "user", "content": "market_id=xyz has had 0 real signals in 40 items scored, threshold=0.6, channel_id=chan_9 feeding it is mostly spam."},
        ],
        response_model=Action,
    )
    print(result)  # one of the three Pydantic shapes, already validated
    print("usage:", result._raw_response.usage)

main()
