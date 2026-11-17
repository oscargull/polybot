from openai import AsyncOpenAI
import json
import httpx

import logging
from typing import Optional, Type, TypeVar

from src.config.config import settings

T = TypeVar("T", bound=object)

logger = logging.getLogger(__name__)


class QwenClient:
    # Qwen3.x thinking models emit <think>...</think> blocks that consume
    # completion budget before the final answer. 4096 leaves headroom for
    # both reasoning and structured JSON; thinking is disabled by default
    # since Scout/Clerk outputs are small and deterministic-preferred.
    def __init__(
        self,
        client: Optional[AsyncOpenAI] = None,
        model: str = settings.qwen.model,
        base_url: str = settings.qwen.api_base,
        max_tokens: Optional[int] = None,
        enable_thinking: Optional[bool] = None,
        timeout: float = 120.0,
    ):
        # Fall back to config values when not explicitly overridden by
        # the caller (e.g. a test injecting a fake client).
        max_tokens = max_tokens if max_tokens is not None else settings.qwen.max_tokens
        enable_thinking = (
            enable_thinking if enable_thinking is not None else settings.qwen.enable_thinking
        )

        # Default to the self-hosted endpoint from settings; an explicit
        # client (e.g. a fake in tests) bypasses base_url entirely.
        self._client = client or AsyncOpenAI(
            api_key="dummy",
            base_url=base_url,
            timeout=timeout,
            http_client=httpx.AsyncClient(
                limits=httpx.Limits(
                    max_connections=4,
                    max_keepalive_connections=1,
                ),
            ),
        )
        self._model = model
        self.base_url = base_url
        self._max_tokens = max_tokens
        self._enable_thinking = enable_thinking

    async def evaluate_contract(
        self,
        system_prompt: str,
        user_prompt: str,
        response_model: Type[T],
        temperature: float = 0.1,
        max_tokens: Optional[int] = None,
    ) -> Optional[T]:
        """
        Executes a one-shot inference call against the local Qwen instance
        and parses the result directly into an explicitly typed I/O contract.
        """
        budget = max_tokens or self._max_tokens
        # chat_template_kwargs disables the thinking preamble in llama.cpp /
        # vLLM Qwen3 templates. Without this the model burns the token budget
        # on <think>...</think> and never emits the structured JSON.
        extra_body = {"chat_template_kwargs": {"enable_thinking": self._enable_thinking}}

        debug_payload = {
            "model": self._model,
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ],
            "response_model": response_model.__name__,
            "max_tokens": budget,
            "temperature": temperature,
        }
        logger.debug("evaluate_contract payload: %s", json.dumps(debug_payload)[:2000])

        try:
            # structured outputs parsed via beta.chat.completions.parse()
            response = await self._client.beta.chat.completions.parse(
                model=self._model,
                messages=[
                    {"role": "system", "content": system_prompt},
                    {"role": "user", "content": user_prompt}
                ],
                temperature=temperature,
                response_format=response_model,
                max_tokens=budget,
                extra_body=extra_body,
            )

            # The structured contract is automatically parsed and validated here
            return response.choices[0].message.parsed
        except Exception as e:
            # Fail silently to the orchestrator layer but log the breakdown
            # Tracks connection drops or malformed syntax without breaking the pipeline
            logger.error(f"Inference failure on model {self._model}: {str(e)}", exc_info=True)
            return None
