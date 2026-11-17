"""
MiniMax model client (cloud, paid).

Uses instructor's Mode.MD_JSON for structured output — MiniMax-M3 is a
thinking model that sometimes emits reasoning + JSON as plain content
instead of as a tool call, which breaks Mode.TOOLS parsing with "does not
support multiple tool calls" errors.  MD_JSON handles both patterns by
extracting JSON from the content field directly.

Token usage is captured on every call for ``agent_runs`` cost tracking
(raw token counts; USD computation is a downstream concern).
"""

import logging
import os
from dataclasses import dataclass
from typing import Optional, Type, TypeVar

import instructor
from openai import AsyncOpenAI
from pydantic import BaseModel

from src.config.config import settings

T = TypeVar("T", bound=BaseModel)

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class InferenceResult:
    """Wraps the parsed contract with token-usage metadata."""
    parsed: T
    prompt_tokens: int
    completion_tokens: int
    total_tokens: int


class MinimaxClient:
    def __init__(
        self,
        client: Optional[AsyncOpenAI] = None,
        model: str = settings.minimax.model,
        base_url: str = settings.minimax.api_base,
        max_tokens: int = 4096,
        max_retries: int = 2,
    ):
        api_key = os.environ.get("MINIMAX_API_KEY")
        if client is None and not api_key:
            raise RuntimeError(
                "MINIMAX_API_KEY is not set — cannot construct MinimaxClient"
            )

        raw = client or AsyncOpenAI(api_key=api_key, base_url=base_url)
        self._client = instructor.from_openai(raw, mode=instructor.Mode.MD_JSON)
        self._model = model
        self.base_url = base_url
        self._max_tokens = max_tokens
        self._max_retries = max_retries

    async def evaluate_contract(
        self,
        system_prompt: str,
        user_prompt: str,
        response_model: Type[T],
        temperature: float = 0.1,
    ) -> Optional[InferenceResult]:
        """
        Executes a one-shot inference call against MiniMax and parses the
        result into an explicitly typed contract via instructor Mode.TOOLS.

        Returns an ``InferenceResult`` wrapping the parsed object + token
        usage, or ``None`` on failure (logged, never raised).
        """
        try:
            response = await self._client.chat.completions.create(
                model=self._model,
                messages=[
                    {"role": "system", "content": system_prompt},
                    {"role": "user", "content": user_prompt},
                ],
                response_model=response_model,
                temperature=temperature,
                max_tokens=self._max_tokens,
                max_retries=self._max_retries,
            )

            usage = response._raw_response.usage
            return InferenceResult(
                parsed=response,
                prompt_tokens=usage.prompt_tokens,
                completion_tokens=usage.completion_tokens,
                total_tokens=usage.total_tokens,
            )
        except Exception as e:
            logger.error(f"Inference failure on model {self._model}: {e}")
            return None
