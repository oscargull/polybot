"""
ingest/ingestor.py

Consumes the scraper's Valkey stream via a consumer group (at-least-once
delivery) and forwards each item onto a shared asyncio.Queue for
downstream consumption (orchestrator -> Clerk).

Design notes:
- One Ingestor instance per stream/channel. Multiple ingestors can feed
  the same shared queue -- N producers, 1 consumer.
- Client is injected (or built from config in build_ingestor), not a
  hidden singleton.
- No sentinel: the orchestrator owns queue lifecycle. Individual
  ingestors can be killed without poisoning the shared queue.
- ACK only after successful enqueue. If the process dies between read and
  enqueue, the entry stays in the PEL and gets reclaimed on restart.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any, Optional

import redis.asyncio as aioredis
from redis.exceptions import ResponseError

from src.config.config import settings
from src.dto.stream_item import StreamItem

logger = logging.getLogger(__name__)


class Ingestor:
    """
    Wraps a single Valkey stream + consumer group and forwards decoded
    entries onto ``out_queue``.
    """

    def __init__(
        self,
        out_queue: asyncio.Queue,
        stream_name: str,
        *,
        group_name: str,
        consumer_name: str,
        channel: Optional[str] = None,
        client: Optional[aioredis.Redis] = None,
        block_ms: Optional[int] = None,
        count: Optional[int] = None,
    ) -> None:
        self._queue = out_queue
        self._stream = stream_name
        self._group = group_name
        self._consumer = consumer_name
        self._channel = channel
        self._client = client
        self._block_ms = block_ms or settings.valkey.block_ms
        self._count = count or settings.valkey.count
        self._stop = asyncio.Event()
        self._dropped_count = 0

    async def _ensure_group(self) -> None:
        try:
            await self._client.xgroup_create(
                self._stream, self._group, id="0", mkstream=True
            )
        except ResponseError as e:
            if "BUSYGROUP" not in str(e):
                raise
            logger.debug("Consumer group %s already exists on %s", self._group, self._stream)

    async def _reclaim_pending(self) -> None:
        try:
            pending = await self._client.xpending_range(
                self._stream, self._group, min="-", max="+", count=self._count,
                consumername=self._consumer,
            )
        except ResponseError:
            return

        if not pending:
            return

        ids = [p["message_id"] for p in pending]
        entries = await self._client.xrange(self._stream, min=ids[0], max=ids[-1])
        for message_id, data in entries:
            await self._forward(message_id, data)

    async def _forward(self, message_id: str, data: dict[str, Any]) -> None:
        item = StreamItem(message_id=message_id, data=data, channel=self._channel)
        try:
            await self._queue.put(item)
        except Exception:
            self._dropped_count += 1
            logger.exception(
                "Failed to enqueue %s (dropped_count=%d); leaving un-ACKed for redelivery",
                message_id, self._dropped_count,
            )
            return
        await self._client.xack(self._stream, self._group, message_id)

    async def run(self) -> None:
        await self._ensure_group()
        await self._reclaim_pending()

        logger.info(
            "Ingestor consuming stream=%s group=%s consumer=%s",
            self._stream, self._group, self._consumer,
        )

        while not self._stop.is_set():
            try:
                response = await self._client.xreadgroup(
                    self._group, self._consumer,
                    {self._stream: ">"},
                    count=self._count, block=self._block_ms,
                )
            except aioredis.ConnectionError:
                logger.exception("Valkey connection error; backing off")
                await asyncio.sleep(1.0)
                continue

            if not response:
                continue

            for _stream_name, messages in response:
                for message_id, data in messages:
                    await self._forward(message_id, data)

        logger.info("Ingestor stopped (stream=%s)", self._stream)

    def stop(self) -> None:
        self._stop.set()

    @property
    def dropped_count(self) -> int:
        return self._dropped_count


async def build_ingestor(
    *,
    out_queue: asyncio.Queue,
    channel: str,
    consumer_name: Optional[str] = None,
) -> Ingestor:
    """
    Convenience factory: builds the Redis client and derives consumer name.

    ``channel`` is the subscription channel name (e.g. 'ukraine_war');
    the full stream key is built from settings.valkey.stream_prefix.
    Consumer name defaults to ``ingest-<channel>`` so N ingestors in the
    same group never collide.
    """
    client = aioredis.from_url(settings.valkey.url, decode_responses=True, socket_timeout=None, socket_connect_timeout=5)
    stream_name = settings.valkey.stream_key(channel)
    consumer = consumer_name or f"ingest-{channel}"
    return Ingestor(
        out_queue,
        stream_name,
        client=client,
        group_name=settings.valkey.group_name,
        consumer_name=consumer,
        channel=channel,
    )


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    logger.info("Ingestor module loaded -- use build_ingestor() to construct")
