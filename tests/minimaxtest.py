# scripts/verify_minimax_structured_output.py
import litellm
from pydantic import BaseModel, Field
from dotenv import load_dotenv
import os

load_dotenv()
#os.environ["MINIMAX_API_KEY"] = os.environ["MINIMAX_API_KEY"]  # litellm reads from env directly

class TestDecision(BaseModel):
    action: str = Field(..., description="one of: watch, reject, defer")
    confidence: float

def main():
    response = litellm.completion(
    model="minimax/MiniMax-M3",
    messages=[
        {"role": "system", "content": "You are a decision engine. Respond only with JSON matching the required schema."},
        {"role": "user", "content": "Should we watch this market? High liquidity, novel topic."},
    ],
    extra_body={"reasoning_split": True},
    response_format=TestDecision,   # LiteLLM will translate this per-provider if supported
    api_base="https://api.minimax.io/v1",
    )
    print("content:", response.choices[0].message.content)
    usage = response.usage
    print("prompt_tokens:", usage.prompt_tokens)
    print("completion_tokens:", usage.completion_tokens)
    print("total_tokens:", usage.total_tokens)
main()
    # print("parsed:", decision)
