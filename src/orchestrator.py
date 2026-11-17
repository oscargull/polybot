import asyncio
import logging

from src.agents.clerk import ClerkAgent, to_db_rows
from src.agents.models.qwen import QwenClient
from src.config.config import settings
from src.dto.stream_item import StreamItem
from src.dto.translate import decode_payload, stream_item_to_data_item
from src.ingest.ingestor import build_ingestor
from src.services.data_ingest_service import (
    get_active_channels,
    insert_data_item,
    insert_scores,
    resolve_market_candidates,
)
from src.storage.db import get_session_factory

logger = logging.getLogger("polybot.orchestrator")

# Maximum concurrent Clerk LLM calls.  The shared queue can buffer
# arbitrarily many items; this cap prevents overwhelming the local
# llama.cpp server while keeping ingest throughput decoupled from
# inference latency.
MAX_CONCURRENT_CLERK = 1


async def _load_channels() -> list[dict]:
    """Fetch active subscription channels from the DB (replaces hardcoded CHANNELS)."""
    session_factory = get_session_factory()
    async with session_factory() as session:
        async with session.begin():
            conn = await session.connection()
            return await get_active_channels(conn)


async def consume(queue: asyncio.Queue) -> None:
    """
    Consumer loop: dequeues items from the shared queue and spawns each as
    a concurrent, semaphore-gated task.  Persistence, tag pre-filter, Clerk
    LLM call, and score insertion all happen inside the spawned task so that
    multiple items can overlap their inference-bound phases.

    ``MAX_CONCURRENT_CLERK`` caps how many Clerk calls run simultaneously,
    preventing the local llama.cpp server from being overwhelmed while
    keeping ingest throughput decoupled from per-item latency.
    """
    clerk = ClerkAgent(client=QwenClient())
    sem = asyncio.Semaphore(MAX_CONCURRENT_CLERK)
    seen = 0
    # Keep live references so tasks aren't GC'd mid-flight.
    _tasks: set[asyncio.Task] = set()

    logger.info("Consumer started (max_concurrent=%d), waiting for items...", MAX_CONCURRENT_CLERK)

    async def _process_one(item: StreamItem, n: int) -> None:
        """End-to-end processing of a single dequeued item."""
        async with sem:
            data_item = stream_item_to_data_item(item)
            logger.info(
                "[item %d] stream=%s msg=%s source=%s author=%s content=%.80s",
                n,
                item.channel or "?",
                item.message_id,
                data_item.source,
                data_item.author,
                (data_item.content or "")[:80],
            )

            session_factory = get_session_factory()
            try:
                async with session_factory() as session:
                    async with session.begin():
                        conn = await session.connection()

                        # --- Persist the raw data item ---
                        sub_id = await _resolve_subscription_id(conn, item.channel)
                        if sub_id is None:
                            logger.warning("No subscription for channel %s, skipping", item.channel)
                            return

                        inserted_id = await insert_data_item(
                           conn, item.message_id, decode_payload(item), sub_id,
                        )
                        if inserted_id is None:
                            logger.debug("Duplicate item %s, skipping", item.message_id)
                            return

                        # --- Tag-first pre-filter (idea-002) ---
                        sub_tag_ids = await _subscription_tag_ids(conn, item.channel)
                        if not sub_tag_ids:
                            logger.debug("Channel %s has no tag_ids yet, skipping", item.channel)
                            return

                        candidates = await resolve_market_candidates(
                            conn, tag_ids=sub_tag_ids,
                        )
                        if not candidates:
                            logger.debug("No candidate markets for item %s, skipping", inserted_id)
                            return

                        logger.info(
                            "[item %d] %d candidate markets after tag filter",
                            n, len(candidates),
                        )

                        # --- Clerk relevance scoring ---
                        clerk_output = await clerk.run(data_item, candidates)
                        if clerk_output is None:
                            logger.warning("Clerk failed for item %s", inserted_id)
                            return

                        # --- Persist scores ---
                        rows = to_db_rows(clerk_output)
                        if rows:
                            await insert_scores(conn, rows)
                            logger.info(
                                "[item %d] Clerk scored %d market(s): %s",
                                n,
                                len(rows),
                                ", ".join(f"{r['market_id']}={r['score']:.2f}" for r in rows),
                            )
                        else:
                            logger.debug("[item %d] Clerk returned no matches", n)

            except Exception:
                logger.exception("Error processing item %s", item.message_id)
            finally:
                queue.task_done()

    while True:
        item: StreamItem = await queue.get()
        seen += 1
        task = asyncio.create_task(_process_one(item, seen))
        _tasks.add(task)
        task.add_done_callback(_tasks.discard)


async def _resolve_subscription_id(conn, channel: str | None) -> int | None:
    """Helper: resolve a channel name to its subscription id."""
    if not channel:
        return None
    from src.services.data_ingest_service import get_subscription_id
    return await get_subscription_id(conn, channel)


async def _subscription_tag_ids(conn, channel: str | None) -> list[int]:
    """Helper: fetch a subscription's tag_ids array."""
    if not channel:
        return []
    from src.storage.models import subscriptions
    from sqlalchemy import select
    row = (
        await conn.execute(
            select(subscriptions.c.tag_ids).where(
                subscriptions.c.channel_name == channel
            )
        )
    ).first()
    return list(row._mapping.get("tag_ids") or []) if row else []


async def main() -> None:
    channels = await _load_channels()
    if not channels:
        logger.warning("No active subscription channels found — nothing to ingest")
        return
    logger.info("Loaded %d active channel(s): %s", len(channels), [c["channel_name"] for c in channels])

    queue: asyncio.Queue = asyncio.Queue()

    ingestors = []
    for ch in channels:
        ing = await build_ingestor(out_queue=queue, channel=ch["channel_name"])
        logger.info(
            "Built ingestor: stream=%s group=%s consumer=%s",
            ing._stream, ing._group, ing._consumer,
        )
        ingestors.append(ing)

    consumer_task = asyncio.create_task(consume(queue), name="consumer")

    tasks = [
        asyncio.create_task(ing.run(), name=f"ingest-{ing._consumer}")
        for ing in ingestors
    ]

    logger.info("Orchestrator running: %d ingestor(s), 1 consumer", len(tasks))

    await asyncio.gather(*tasks)
    consumer_task.cancel()

async def market_run() -> None:
    """Placeholder for the market discovery scan entrypoint (see market_watch)."""
    await run_discovery_scan()


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s | %(message)s",
    )
    asyncio.run(main())
