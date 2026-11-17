from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from typing import Optional

from polymarket import AsyncPublicClient

logger = logging.getLogger(__name__)


@dataclass
class TrackedMarket:
    """SDK event only carries asset_id/token_id — wrap it with our internal
    market_id so the consumer knows which market this event belongs to."""

    market_id: str
    event: object  # polymarket-sdk discriminated MarketEvent union


@dataclass
class WatchBundle:
    """Per-market state: the SDK stream handle and the pump task that bridges
    its events into the shared queue."""

    stream: object  # AsyncSubscriptionHandle
    pump_task: asyncio.Task


_SENTINEL = object()


class WebsocketClient:
    """Thin wrapper around AsyncPublicClient's WebSocket subscriptions.

    One SDK stream handle per market, dynamically added/removed at runtime.
    All events fan into a single asyncio.Queue consumed by one async generator.

    Usage::

        client = AsyncPublicClient()
        ws = WebsocketClient(client)

        await ws.watch("market-123", MarketSpec(token_ids=["abc"]))
        await ws.watch("market-456", MarketSpec(token_ids=["def"]))

        async for tm in ws.events():
            print(tm.market_id, tm.event.type, tm.event.payload)

        await ws.unwatch("market-123")
        await ws.shutdown()
    """

    def __init__(
        self,
        client: Optional[AsyncPublicClient] = None,
        queue_maxsize: int = 1000,
    ) -> None:
        self._client = client or AsyncPublicClient()
        self._watchlist: dict[str, WatchBundle] = {}
        self._queue: asyncio.Queue[TrackedMarket | object] = asyncio.Queue(maxsize=queue_maxsize)
        self._dropped: dict[str, int] = {}

    async def watch(self, market_id: str, *specs: object) -> None:
        """Open a subscription stream for a market.

        Pass one or more SDK spec objects (MarketSpec, CryptoPricesSpec, etc.).
        Multiple specs are merged by the SDK into a single stream handle.

        No-op if the market is already being watched.
        """
        if market_id in self._watchlist:
            logger.debug("already watching market_id=%s, skipping", market_id)
            return

        stream = await self._client.subscribe(list(specs))
        pump_task = asyncio.create_task(
            self._pump(market_id, stream), name=f"ws-pump-{market_id}"
        )
        self._watchlist[market_id] = WatchBundle(stream=stream, pump_task=pump_task)
        self._dropped[market_id] = 0
        logger.info("watching market_id=%s", market_id)

    async def unwatch(self, market_id: str) -> None:
        """Close just this market's stream. Every other watch is untouched."""
        bundle = self._watchlist.pop(market_id, None)
        if bundle is None:
            return

        bundle.pump_task.cancel()
        try:
            await bundle.pump_task
        except asyncio.CancelledError:
            pass
        logger.info("unwatched market_id=%s", market_id)

    async def events(self):
        """Single shared async generator over every watched market's events.

        Yields until shutdown() is called. Intended to have exactly one
        consumer (monitor/market_watcher.py).
        """
        while True:
            tm = await self._queue.get()
            if tm is _SENTINEL:
                return
            yield tm

    def dropped(self, market_id: str) -> int:
        """How many events have been dropped at this wrapper's queue level
        for a given market. Non-zero means the consumer is falling behind."""
        return self._dropped.get(market_id, 0)

    async def shutdown(self) -> None:
        """Close every open stream, cancel every pump, and signal the consumer
        to stop iterating."""
        for market_id in list(self._watchlist.keys()):
            await self.unwatch(market_id)
        self._queue.put_nowait(_SENTINEL)

    async def _pump(self, market_id: str, stream) -> None:
        """Background task: read from one market's SDK stream and push events
        onto the shared queue, tagged with our internal market_id."""
        try:
            async with stream as active_stream:
                async for event in active_stream:
                    tm = TrackedMarket(market_id=market_id, event=event)

                    # Push to shared queue with drop-oldest backpressure.
                    try:
                        self._queue.put_nowait(tm)
                    except asyncio.QueueFull:
                        self._queue.get_nowait()
                        self._queue.put_nowait(tm)
                        self._dropped[market_id] += 1
                        logger.warning(
                            "shared queue full for market_id=%s, dropped oldest (total=%d)",
                            market_id,
                            self._dropped[market_id],
                        )

                    # Log SDK-level drops so internal backpressure is visible.
                    sdk_dropped = getattr(stream, "dropped", None)
                    if sdk_dropped:
                        logger.debug(
                            "sdk stream dropped=%s for market_id=%s",
                            sdk_dropped,
                            market_id,
                        )
        except asyncio.CancelledError:
            pass
        except Exception:
            logger.exception("pump task crashed for market_id=%s", market_id)


# --- Quick smoketest --------------------------------------------------

async def _demo():
    from polymarket.streams._specs import MarketSpec

    logging.basicConfig(level=logging.INFO)

    async with AsyncPublicClient() as client:
        ws = WebsocketClient(client)

        await ws.watch(
            "703257",
            MarketSpec(
                token_ids=[
                    "107505882767731489358349912513945399560393482969656700824895970500493757150417"
                ],
                custom_feature_enabled=True,
            ),
        )

        consumer_task = asyncio.create_task(_consume(ws))

        await asyncio.sleep(20)
        consumer_task.cancel()
        await ws.shutdown()


async def _consume(ws: WebsocketClient) -> None:
    async for tm in ws.events():
        print(f"[{tm.market_id}] {tm.event.type} -> {tm.event.payload}")


if __name__ == "__main__":
    asyncio.run(_demo())
