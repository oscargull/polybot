# scripts/verify_minimax_structured_output.py
import instructor
from openai import OpenAI
from pydantic import BaseModel, Field
from dotenv import load_dotenv
import os

load_dotenv()
#os.environ["MINIMAX_API_KEY"] = os.environ["MINIMAX_API_KEY"]  # litellm reads from env directly

class TestDecision(BaseModel):
    action: str = Field(..., description="one of: watch, reject, defer")
    confidence: float

def main():
    client = OpenAI(
        api_key=os.getenv("MINIMAX_API_KEY"),
        base_url="https://api.minimax.io/v1",
    )
    patched_client = instructor.from_openai(
        client,
        mode=instructor.Mode.TOOLS
    )

    response = patched_client.chat.completions.create(
        model="MiniMax-M3",
        messages=[
            {"role": "system", "content": "You are a decision engine. Respond only with JSON matching the required schema."},
            {"role": "user", "content": "Should we watch this market? High liquidity, novel topic."},
        ],
        response_model=TestDecision,
    )
    print("content:", response)
    usage = response._raw_response.usage
    print("prompt_tokens:", usage.prompt_tokens)
    print("completion_tokens:", usage.completion_tokens)
    print("total_tokens:", usage.total_tokens)

main()
    # print("parsed:", decision)
