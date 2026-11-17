from src.platform.market_data_client import MarketDataClient
from polymarket import Tag, Event, Market
import asyncio


async def _main() -> None:
    mdc = MarketDataClient()
    tags = await mdc.get_tags()

    for tag in tags:
        print(f"Tag ID: {tag.id}, Label: {tag.label}")

    tag: Tag = await mdc.get_tag(tag_id="979")

    event: Event = await mdc.get_event_by_slug('us-iran-final-nuclear-deal-by-20260621201254412')
    for tag in event.tags:
        print(f"Event Tag ID: {tag.id}, Label: {tag.label}")
asyncio.run(_main())
