"""
Polymarket market-data client built on the native ``polymarket`` py-sdk.

Wraps :class:`polymarket.AsyncPublicClient` to expose the same flat method
surface used across the rest of the codebase.  Where the SDK provides a
native method we delegate to it directly (events, markets, tags, series,
search, positions, trades, activity, holders, value, open-interest,
leaderboards, comments).  A handful of read-only public endpoints that the
SDK does not yet cover (PnL timeseries, user profit/volume metrics,
leaderboard rank) are fetched with a lightweight ``httpx`` helper against
the same public APIs the legacy client used.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import UTC, datetime
from decimal import Decimal
from typing import Literal, Optional, Union

import httpx
from polymarket import AsyncPublicClient, Event, Market
from polymarket.models import Tag
from polymarket.pagination import AsyncPaginator

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

BASE_URL = "https://polymarket.com/"
USER_PNL_URL = "https://user-pnl-api.polymarket.com/user-pnl"
LB_API_URL = "https://lb-api.polymarket.com"

# Window labels accepted by lb-api / user-pnl-api.
_LB_WINDOW: dict[str, str] = {
    "1d": "1d",
    "7d": "7d",
    "30d": "30d",
    "all": "all",
}

# Map our public period labels to the user-pnl-api ``interval`` values.
_PNL_PERIOD: dict[str, str] = {
    "all": "all",
    "1m": "1m",
    "1w": "1w",
    "1d": "1d",
}


class MarketDataClient:
    """Polymarket market-data wrapper around :class:`polymarket.AsyncPublicClient`."""

    def __init__(self, client: Optional[AsyncPublicClient] = None):
        self._client = client or AsyncPublicClient()
        self._base_url = BASE_URL
        self._http = httpx.AsyncClient(http2=True, timeout=30.0)

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    @staticmethod
    async def _drain(paginator: AsyncPaginator, limit: Optional[int] = None) -> list:
        """Drain an async paginator into a list, optionally capping the item count."""
        cap = None if limit is None else max(limit, 0)
        out: list = []
        async for item in paginator.iter_items():
            if cap is not None and len(out) >= cap:
                break
            out.append(item)
        return out

    @staticmethod
    async def _drain_offset(
        paginator: AsyncPaginator, limit: int, offset: int
    ) -> list:
        """Drain an async paginator honouring an offset then a limit."""
        items = paginator.iter_items()
        remaining = max(offset, 0)
        if remaining:
            async for _ in items:
                remaining -= 1
                if remaining == 0:
                    break
        out: list = []
        cap = max(limit, 0)
        async for item in items:
            if len(out) >= cap:
                break
            out.append(item)
        return out

    @staticmethod
    def _coerce_ids(value) -> Optional[list]:
        if value is None:
            return None
        if isinstance(value, (str, int)):
            return [value]
        return list(value)

    async def _get_json(self, url: str, params: Optional[dict] = None):
        response = await self._http.get(url, params=params)
        response.raise_for_status()
        return response.json()

    # ------------------------------------------------------------------
    # Health
    # ------------------------------------------------------------------

    async def test_connection(self) -> bool:
        """Health check against the data API."""
        try:
            payload = await self._client._ctx.data.get_json("/")
            return bool(payload.get("data"))
        except Exception:
            logger.exception("Data API health check failed")
            return False

    # ------------------------------------------------------------------
    # EVENT DATA
    # ------------------------------------------------------------------

    async def get_event(self, event_id: str) -> Event:
        """Single event by ID."""
        return await self._client.get_event(id=str(event_id))

    async def get_event_by_slug(self, slug: str) -> Event:
        """Single event by slug."""
        return await self._client.get_event(slug=slug)

    async def get_event_id_by_slug(self, slug: str) -> Optional[str]:
        """Resolve an event ID from its slug."""
        event = await self.get_event_by_slug(slug)
        return event.id

    async def get_events(
        self,
        limit: int = 100,
        active: bool = True,
        tag: Optional[str] = None,
    ) -> list[Event]:
        """Events list (active/closed/tag filter, pagination)."""
        paginator = self._client.list_events(
            closed=not active,
            tag_slug=tag,
            page_size=min(limit, 500) or 500,
        )
        return await self._drain(paginator, limit)

    async def get_all_events(
        self,
        min_liquidity: Optional[float] = None,
        min_volume: Optional[float] = None,
        tag: Optional[str] = None,
        tag_ids: Optional[list[int]] = None,
    ) -> list[Event]:
        """Auto-paginated fetch of all events with liquidity/volume/tag filters."""
        paginator = self._client.list_events(
            liquidity_min=min_liquidity,
            volume_min=min_volume,
            tag_slug=tag,
            tag_ids=tag_ids,
            page_size=500,
        )
        return await self._drain(paginator)

    async def iter_events(
        self,
        min_liquidity: Optional[float] = None,
        min_volume: Optional[float] = None,
        tag: Optional[str] = None,
        tag_ids: Optional[list[int]] = None,
    ):
        """Async generator: yield events one at a time as they paginate in.

        Streaming counterpart to :meth:`get_all_events`.  Yields each event
        immediately so the caller can process and release it before the next
        page is fetched, keeping peak memory at one page instead of the full
        dataset.
        """
        paginator = self._client.list_events(
            liquidity_min=min_liquidity,
            volume_min=min_volume,
            tag_slug=tag,
            tag_ids=tag_ids,
            page_size=500,
        )
        async for item in paginator.iter_items():
            yield item

    # ------------------------------------------------------------------
    # TAGS
    # ------------------------------------------------------------------

    async def get_tags(self, limit: int = 300, include_templates: bool = False) -> list[Tag]:
        """Tags via the SDK paginator.

        WARNING: the Gamma /tags endpoint caps at 100 results per request
        regardless of page_size.  The SDK paginator only fetches the first
        page for this endpoint, so this method returns at most 100 tags.
        Use :meth:`get_all_tags` for exhaustive offset pagination.
        """
        paginator = self._client.list_tags(
            include_template=include_templates,
            page_size=min(limit, 500) or 500,
        )
        return await self._drain(paginator, limit)

    async def get_all_tags(self, include_templates: bool = False) -> list[dict]:
        """Exhaustive tag fetch via manual offset pagination.

        The Gamma /tags endpoint silently caps ``limit`` at 100 per request.
        This method pages through ``offset`` in steps of 100 until an empty
        page is returned, yielding the full tag registry (currently ~6.7k).

        Returns raw dicts (not Tag models) to avoid parsing overhead for the
        bulk-sync path; the market-per-market upsert path is where validated
        Tag objects matter.
        """
        tags_url = "https://gamma-api.polymarket.com/tags"
        out: list[dict] = []
        offset = 0
        while True:
            batch = await self._get_json(tags_url, params={
                "limit": 100,
                "offset": offset,
                "include_template": str(include_templates).lower(),
            })
            if not batch:
                break
            out.extend(batch)
            offset += len(batch)
        return out

    async def get_tag(self, tag_id: Union[int, str]) -> Tag:
        """Single tag by ID."""
        return await self._client.get_tag(id=str(tag_id))

    # ------------------------------------------------------------------
    # MARKETS
    # ------------------------------------------------------------------

    async def get_markets(
        self,
        limit: int = 500,
        active: Optional[bool] = True,
        closed: Optional[bool] = False,
    ) -> list[Market]:
        """Markets list (active/closed filter, pagination)."""
        paginator = self._client.list_markets(
            closed=closed if closed is not None else (not active if active is not None else None),
            page_size=min(limit, 500) or 500,
        )
        return await self._drain(paginator, limit)

    async def get_all_current_markets(
        self,
        filter_clob_enabled: bool = False,
        min_liquidity: Optional[float] = None,
        min_volume: Optional[float] = None,
    ) -> list[Market]:
        """Auto-paginated fetch of all markets with optional CLOB/liquidity/volume filters."""
        paginator = self._client.list_markets(
            closed=False,
            liquidity_num_min=min_liquidity,
            volume_num_min=min_volume,
            page_size=500,
        )
        markets = await self._drain(paginator)
        if filter_clob_enabled:
            markets = [m for m in markets if m.state.enable_order_book]
        return markets

    async def get_market(self, market_id: Union[int, str]) -> Market:
        """Single market by ID."""
        return await self._client.get_market(id=str(market_id))

    async def get_market_by_slug(self, slug: str) -> Market:
        """Single market by slug."""
        return await self._client.get_market(slug=slug)

    async def get_tokens_by_slug(self, slug: str) -> dict:
        """Fetch token_ids and outcomes for a market by slug.

        Returns a dict with ``outcomes`` (labels) and ``token_ids``.
        """
        market = await self.get_market_by_slug(slug)
        outcomes = market.outcomes
        return {
            "outcomes": [outcomes.yes.label, outcomes.no.label],
            "token_ids": [outcomes.yes.token_id, outcomes.no.token_id],
        }

    async def get_tokens_by_id(self, market_id: Union[int, str]) -> dict:
        """Fetch token_ids and outcomes for a market by ID.

        Returns a dict with ``outcomes`` (labels) and ``token_ids``.
        """
        market = await self.get_market(market_id)
        outcomes = market.outcomes
        return {
            "outcomes": [outcomes.yes.label, outcomes.no.label],
            "token_ids": [outcomes.yes.token_id, outcomes.no.token_id],
        }

    async def get_markets_by_event_id(self, id: str):
        event = await self._client.get_event(id=str(id))
        return event.markets


    async def get_clob_markets(
        self,
        min_liquidity: float = 1000.0,
        limit: int = 100,
    ) -> list[Market]:
        """Active markets with enableOrderBook and min_liquidity filter."""
        paginator = self._client.list_markets(
            closed=False,
            liquidity_num_min=min_liquidity,
            page_size=min(limit, 500) or 500,
        )
        markets = await self._drain(paginator, limit)
        return [m for m in markets if m.state.enable_order_book]

    # ------------------------------------------------------------------
    # SEARCH
    # ------------------------------------------------------------------

    async def search(
        self,
        query: str,
        limit_per_type: int = 50,
        sort: Literal[
            "volume", "volume_24hr", "liquidity", "start_date", "end_date", "competitive"
        ] = "volume",
        status: Literal["active", "resolved"] = "active",
    ):
        """Multi-type search (events, markets, tags, profiles) by keyword."""
        paginator = self._client.search(
            q=query,
            sort=sort,
            events_status=status,
            page_size=min(limit_per_type, 50) or 10,
        )
        return await self._drain(paginator, limit_per_type)

    # ------------------------------------------------------------------
    # POSITIONS
    # ------------------------------------------------------------------

    async def get_all_positions(self, user: str, size_threshold: float = 0.0) -> list:
        """All positions for a user via the data API (auto-paginated)."""
        paginator = self._client.list_positions(
            user=user,
            size_threshold=size_threshold,
            page_size=500,
        )
        return await self._drain(paginator)

    async def get_positions(
        self,
        user: str,
        condition_id: Optional[Union[str, list[str]]] = None,
        event_id: Optional[Union[int, list[int]]] = None,
        size_threshold: float = 1.0,
        redeemable: bool = False,
        mergeable: bool = False,
        title: Optional[str] = None,
        limit: int = 100,
        offset: int = 0,
        sort_by: Literal[
            "TOKENS", "CURRENT", "INITIAL", "CASHPNL", "PERCENTPNL", "TITLE", "RESOLVING", "PRICE", "AVGPRICE"
        ] = "TOKENS",
        sort_direction: Literal["ASC", "DESC"] = "DESC",
    ) -> list:
        """Positions with filters (condition_id, event_id, sort, pagination)."""
        paginator = self._client.list_positions(
            user=user,
            market=condition_id,
            event_id=event_id,
            size_threshold=size_threshold,
            redeemable=redeemable,
            mergeable=mergeable,
            title=title,
            sort_by=sort_by,
            sort_direction=sort_direction,
            page_size=min(limit, 500) or 500,
        )
        # Honour the explicit offset by skipping items before applying the limit.
        return await self._drain_offset(paginator, limit, offset)

    async def get_closed_positions(
        self,
        user: str,
        condition_ids: Optional[Union[str, list[str]]] = None,
    ) -> list:
        """All closed/settled positions for a user."""
        paginator = self._client.list_closed_positions(
            user=user,
            market=condition_ids,
            page_size=500,
        )
        return await self._drain(paginator)

    # ------------------------------------------------------------------
    # TRADES & ACTIVITY
    # ------------------------------------------------------------------

    async def get_trades(
        self,
        limit: int = 100,
        offset: int = 0,
        taker_only: bool = True,
        filter_type: Optional[Literal["CASH", "TOKENS"]] = None,
        filter_amount: Optional[float] = None,
        condition_id: Optional[Union[str, list[str]]] = None,
        event_id: Optional[Union[int, list[int]]] = None,
        user: Optional[str] = None,
        side: Optional[Literal["BUY", "SELL"]] = None,
    ) -> list:
        """Trade history with filters (taker_only, CASH/TOKENS threshold, side, pagination)."""
        paginator = self._client.list_trades(
            user=user,
            market=condition_id,
            event_id=self._coerce_ids(event_id) if event_id is not None else None,
            side=side,
            taker_only=taker_only,
            filter_type=filter_type,
            filter_amount=filter_amount,
            page_size=min(limit, 500) or 500,
        )
        return await self._drain_offset(paginator, limit, offset)

    async def get_activity(
        self,
        user: str,
        limit: int = 100,
        offset: int = 0,
        condition_id: Optional[Union[str, list[str]]] = None,
        event_id: Optional[Union[int, list[int]]] = None,
        type: Optional[
            Union[
                Literal["TRADE", "SPLIT", "MERGE", "REDEEM", "REWARD", "CONVERSION"],
                list,
            ]
        ] = None,
        start: Optional[datetime] = None,
        end: Optional[datetime] = None,
        side: Optional[Literal["BUY", "SELL"]] = None,
        sort_by: Literal["TIMESTAMP", "TOKENS", "CASH"] = "TIMESTAMP",
        sort_direction: Literal["ASC", "DESC"] = "DESC",
    ) -> list:
        """Full activity feed (TRADE, SPLIT, MERGE, REDEEM, REWARD, CONVERSION) with filters."""
        activity_types = None
        if isinstance(type, str):
            activity_types = [type]
        elif isinstance(type, list):
            activity_types = type

        paginator = self._client.list_activity(
            user=user,
            market=condition_id,
            event_id=event_id,
            activity_types=activity_types,
            side=side,
            sort_by=sort_by,
            sort_direction=sort_direction,
            start=int(start.timestamp()) if start else None,
            end=int(end.timestamp()) if end else None,
            page_size=min(limit, 500) or 500,
        )
        return await self._drain_offset(paginator, limit, offset)

    # ------------------------------------------------------------------
    # HOLDERS / VALUE / OPEN INTEREST / VOLUME
    # ------------------------------------------------------------------

    async def get_holders(
        self,
        condition_id: str,
        limit: int = 500,
        min_balance: int = 1,
    ) -> list:
        """Top token holders for a condition_id with min_balance threshold."""
        holders = await self._client.get_market_holders(
            market=[condition_id],
            limit=limit,
            min_balance=min_balance,
        )
        return list(holders)

    async def get_value(
        self,
        user: str,
        condition_ids: Optional[Union[str, list[str]]] = None,
    ):
        """Current portfolio value (total or per-market breakdown)."""
        values = await self._client.get_portfolio_values(
            user=user,
            market=self._coerce_ids(condition_ids) if condition_ids is not None else None,
        )
        return values[0] if values else None

    async def get_open_interest(
        self,
        condition_ids: Optional[Union[str, list[str]]] = None,
    ) -> list:
        """Open interest per market (total outstanding tokens)."""
        oi = await self._client.get_open_interests(
            market=self._coerce_ids(condition_ids) if condition_ids is not None else None,
        )
        return list(oi)

    async def get_live_volume(self, event_id: int):
        """Real-time volume for an event."""
        volumes = await self._client.get_event_live_volumes(id=str(event_id))
        return volumes[0] if volumes else None

    async def get_total_markets_traded(self, user: str) -> int:
        """Count of unique markets a user has traded."""
        result = await self._client.get_traded_market_count(user=user)
        return result.traded or 0

    # ------------------------------------------------------------------
    # PNL / METRICS / LEADERBOARD  (direct public-API calls)
    # ------------------------------------------------------------------

    async def get_pnl(
        self,
        user: str,
        period: Literal["all", "1m", "1w", "1d"] = "all",
        frequency: Literal["1h", "3h", "12h", "1d"] = "1h",
    ) -> list:
        """PnL timeseries (period: all/1m/1w/1d, frequency: 1h/3h/12h/1d)."""
        params = {
            "user_address": user,
            "interval": _PNL_PERIOD.get(period, period),
            "fidelity": frequency,
        }
        return await self._get_json(USER_PNL_URL, params=params)

    async def get_user_metric(
        self,
        user: str,
        metric: Literal["profit", "volume"] = "profit",
        window: Literal["1d", "7d", "30d", "all"] = "all",
    ):
        """Profit or volume metric over a time window (1d/7d/30d/all)."""
        params = {"address": user, "window": _LB_WINDOW.get(window, window), "limit": 1}
        data = await self._get_json(f"{LB_API_URL}/{metric}", params=params)
        return data[0] if data else None

    async def get_leaderboard_user_rank(
        self,
        user: str,
        metric: Literal["profit", "volume"] = "profit",
        window: Literal["1d", "7d", "30d", "all"] = "all",
    ):
        """A single user's rank by profit or volume."""
        params = {
            "address": user,
            "window": _LB_WINDOW.get(window, window),
            "rankType": "pnl" if metric == "profit" else "vol",
        }
        data = await self._get_json(f"{LB_API_URL}/rank", params=params)
        return data[0] if data else None

    async def get_leaderboard_top_users(
        self,
        metric: Literal["profit", "volume"] = "profit",
        window: Literal["1d", "7d", "30d", "all"] = "all",
        limit: int = 100,
    ) -> list:
        """Top N users from the leaderboard."""
        params = {"window": _LB_WINDOW.get(window, window), "limit": min(limit, 100)}
        return await self._get_json(f"{LB_API_URL}/{metric}", params=params)

    # ------------------------------------------------------------------
    # SERIES & COMMENTS
    # ------------------------------------------------------------------

    async def get_series(
        self,
        limit: int = 300,
        closed: Optional[bool] = False,
        include_chat: bool = False,
    ) -> list:
        """Recurring event series (optional closed/chat flags)."""
        paginator = self._client.list_series(
            closed=closed,
            page_size=min(limit, 500) or 500,
        )
        return await self._drain(paginator, limit)

    async def get_comments(
        self,
        parent_entity_type: Literal["Event", "Series", "market"],
        parent_entity_id: int,
        limit: int = 100,
    ) -> list:
        """Comments for an entity (Event, Series, or market)."""
        paginator = self._client.list_comments(
            parent_entity_id=str(parent_entity_id),
            parent_entity_type=parent_entity_type,
            page_size=min(limit, 500) or 500,
        )
        return await self._drain(paginator, limit)


async def _main():
    marketclient = MarketDataClient()
    event = await marketclient.get_event("90177")
    print(f"Event: {event.title}")
    print(f"Markets: {len(event.markets)}")
    for m in event.markets:
        print(m.id)
    print()
    print(f"test_connection: {await marketclient.test_connection()}")
    print()

    # Test get_tokens_by_id on the first market in the event.
    if event.markets:
        first_market = event.markets[0]
        tokens = await marketclient.get_tokens_by_id(first_market.id)
        print(f"Market: {first_market.question}")
        for index, token_id in enumerate(tokens["token_ids"]):
            print(f"Outcome: {tokens['outcomes'][index]} -> Token ID: {token_id}")


if __name__ == "__main__":
    asyncio.run(_main())
