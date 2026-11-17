"""
Polymarket CLOB trading client built on the native ``polymarket`` py-sdk.

Wraps :class:`polymarket.AsyncSecureClient` to expose the same flat method
surface used across the rest of the codebase.  Delegates directly to SDK
methods for order book & pricing queries, active-order and trade-history
pagination, order placement/cancellation, and on-chain approvals.  Balances
use the authenticated :meth:`get_balance_allowance` endpoint plus direct
ERC-20/ERC-1155 ``eth_call`` reads for the on-chain wallet.
"""

from __future__ import annotations

import asyncio
import logging
import os
from datetime import UTC, datetime
from decimal import Decimal
from typing import Optional

from dotenv import load_dotenv
from eth_abi.abi import decode as abi_decode
from eth_abi.abi import encode as abi_encode
from eth_utils.crypto import keccak
from polymarket import (
    AsyncSecureClient,
    BuilderApiKey,
    CancelOrdersResponse,
    ClobTrade,
    Market,
    OpenOrder,
    OrderBook,
    OrderResponse,
    TransactionOutcome,
)
from polymarket.models.types import OrderSide
from polymarket.pagination import AsyncPaginator

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# USDC has 6 decimals; outcome tokens (ERC-1155) have no decimals.
_USDC_DECIMALS = 6
_ERC20_BALANCE_OF_SELECTOR = keccak(b"balanceOf(address)")[:4]

def _base_to_human(base_units: int, decimals: int) -> float:
    """Convert base-unit integer to a human-readable float."""
    return base_units / (10 ** decimals) if base_units else 0.0

class OrderBookClient:
    """Polymarket CLOB wrapper around :class:`polymarket.AsyncSecureClient`."""

    def __init__(self, client: AsyncSecureClient):
        self._client = client

    @classmethod
    async def create(
        cls, client: Optional[AsyncSecureClient] = None
    ) -> "OrderBookClient":
        """Build an :class:`OrderBookClient`, deriving credentials from env.

        Pass a pre-built ``client`` to skip env-based construction.
        """
        if client is None:
            load_dotenv()
            private_key = os.environ["POLYGON_PRIVATE_KEY"]
            builder = BuilderApiKey(
                key=os.environ["POLY_BUILDER_API_KEY"],
                secret=os.environ["POLY_BUILDER_SECRET"],
                passphrase=os.environ["POLY_BUILDER_PASSPHRASE"],
            )
            client = await AsyncSecureClient.create(
                private_key=private_key, api_key=builder
            )
        return cls(client)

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
    def _iso(dt: Optional[datetime]) -> Optional[str]:
        """Format a datetime as an ISO-8601 string for trade-history filters."""
        if dt is None:
            return None
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=UTC)
        return dt.isoformat()

    # ------------------------------------------------------------------
    # Connection & Health
    # ------------------------------------------------------------------

    async def test_connection(self) -> bool:
        """Health check against the authenticated CLOB API."""
        try:
            await self._client.fetch_api_keys()
            return True
        except Exception:
            logger.exception("CLOB connection check failed")
            return False

    def get_server_time(self) -> datetime:
        """Current UTC time (used as a local proxy for server timestamp sync)."""
        return datetime.now(UTC)

    # ------------------------------------------------------------------
    # Credentials
    # ------------------------------------------------------------------

    async def get_api_keys(self) -> dict:
        """All API key identifiers for the authenticated wallet."""
        keys = await self._client.fetch_api_keys()
        return {"api_keys": list(keys)}

    async def refresh_credentials(self) -> AsyncSecureClient:
        """Build a new AsyncSecureClient that derives fresh API credentials.

        The previous client is closed.  The returned client replaces any
        cached credentials on the server with a newly derived set.
        """
        old = self._client
        new_client = await AsyncSecureClient.create(private_key=old.signer)
        await old.close()
        self._client = new_client
        return new_client

    async def delete_api_keys(self) -> str:
        """Revoke the API key currently used by this client."""
        await self._client.delete_api_key()
        return "deleted"

    # ------------------------------------------------------------------
    # Balances
    # ------------------------------------------------------------------

    async def get_usdc_balance(self) -> float:
        """Off-chain CLOB USDC balance (trading balance), in human units."""
        balance = await self._client.get_balance_allowance(asset_type="COLLATERAL")
        return _base_to_human(balance.balance, _USDC_DECIMALS)

    async def get_token_balance(self, token_id: str) -> float:
        """Balance of a specific outcome token (shares), as a float."""
        balance = await self._client.get_balance_allowance(
            asset_type="CONDITIONAL", token_id=token_id
        )
        return float(balance.balance)

    async def get_onchain_usdc_balance(self) -> float:
        """On-chain wallet USDC balance (separate from the CLOB balance)."""
        env = self._client.environment
        wallet = self._client.wallet
        data = abi_encode(["address"], [wallet])
        call_data = "0x" + (_ERC20_BALANCE_OF_SELECTOR + data).hex()
        result = await self._client._ctx.rpc.eth_call(to=env.collateral_token, data=call_data)
        raw = abi_decode(["uint256"], bytes.fromhex(result.removeprefix("0x")))[0]
        return _base_to_human(int(raw), _USDC_DECIMALS)

    # ------------------------------------------------------------------
    # Order Book & Pricing
    # ------------------------------------------------------------------

    async def get_order_book(self, token_id: str) -> OrderBook:
        """Full bid/ask order book for a token."""
        return await self._client.get_order_book(token_id=token_id)

    async def get_midpoint_price(self, token_id: str) -> Decimal:
        """Mid-market price for a token."""
        return await self._client.get_midpoint(token_id=token_id)

    async def get_best_bid_ask(self, token_id: str) -> tuple[Decimal, Decimal]:
        """Best bid and best ask prices for a token."""
        bid = await self._client.get_price(token_id=token_id, side="BUY")
        ask = await self._client.get_price(token_id=token_id, side="SELL")
        return bid, ask

    async def get_spread(self, token_id: str) -> Decimal:
        """Bid-ask spread as a decimal."""
        return await self._client.get_spread(token_id=token_id)

    # ------------------------------------------------------------------
    # Active Orders
    # ------------------------------------------------------------------

    async def get_active_orders(
        self,
        order_id: Optional[str] = None,
        condition_id: Optional[str] = None,
        token_id: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> list[OpenOrder]:
        """Open orders (filterable by order_id, condition_id, token_id)."""
        paginator = self._client.list_open_orders(
            id=order_id, market=condition_id, token_id=token_id
        )
        return await self._drain(paginator, limit)

    # ------------------------------------------------------------------
    # Market & Trade History
    # ------------------------------------------------------------------

    async def get_market(self, condition_id: str) -> Market:
        """CLOB market details by condition_id."""
        return await self._client.get_market(id=condition_id)

    async def get_trade_history(
        self,
        condition_id: Optional[str] = None,
        token_id: Optional[str] = None,
        trade_id: Optional[str] = None,
        before: Optional[datetime] = None,
        after: Optional[datetime] = None,
        address: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> list[ClobTrade]:
        """Trade history with filters (condition, token, time range, address)."""
        paginator = self._client.list_account_trades(
            market=condition_id,
            token_id=token_id,
            id=trade_id,
            maker_address=address,
            before=self._iso(before),
            after=self._iso(after),
        )
        return await self._drain(paginator, limit)

    # ============================================================
    # Order / Transaction operations
    # ============================================================

    async def cancel_order(self, order_id: str) -> CancelOrdersResponse:
        """Cancel a specific order by ID."""
        return await self._client.cancel_order(order_id=order_id)

    async def cancel_all_orders(self) -> CancelOrdersResponse:
        """Cancel all active orders."""
        return await self._client.cancel_all()

    async def create_limit_order(
        self,
        token_id: str,
        side: OrderSide,
        price: float,
        size: float,
        order_type: str = "GTC",
    ) -> OrderResponse:
        """Post a limit order (BUY/SELL, price + size, GTC/GTD).

        IOC/FOK semantics are not supported for limit orders; pass
        ``create_market_order`` for immediate-or-cancel fills.
        """
        post_only = order_type.upper() == "GTC"
        return await self._client.place_limit_order(
            token_id=token_id,
            side=side,
            price=price,
            size=size,
            post_only=post_only,
        )

    async def create_market_order(
        self,
        token_id: str,
        side: OrderSide,
        amount: float,
        order_type: str = "FOK",
    ) -> OrderResponse:
        """Post a market order (executes immediately at current book price).

        BUY uses ``amount`` as USDC spend. SELL uses ``amount`` as shares.
        ``order_type`` is FOK (fill-or-kill) or FAK (fill-and-kill).
        """
        kwargs = {
            "token_id": token_id,
            "side": side,
            "order_type": order_type.upper(),
        }
        if side == "BUY":
            kwargs["amount"] = amount
        else:
            kwargs["shares"] = amount
        return await self._client.place_market_order(**kwargs)

    async def approve_usdc(
        self, spender: str, amount: Optional[int] = None
    ) -> TransactionOutcome:
        """On-chain USDC approval for a spender (one-time setup, spends gas).

        ``amount`` is in base units; omit it to approve the maximum value.
        """
        env = self._client.environment
        resolved = "max" if amount is None else amount
        handle = await self._client.approve_erc20(
            token_address=env.collateral_token,
            spender_address=spender,
            amount=resolved,
        )
        return await handle.wait()

    async def approve_ctf(
        self, operator: str, approved: bool = True
    ) -> TransactionOutcome:
        """On-chain CTF setApprovalForAll (one-time setup, spends gas)."""
        env = self._client.environment
        handle = await self._client.approve_erc1155_for_all(
            token_address=env.conditional_tokens,
            operator_address=operator,
            approved=approved,
        )
        return await handle.wait()

    async def setup_all_approvals(self) -> None:
        """Approve all standard trading allowances (USDC + CTF for exchange, neg-risk).

        Already-approved allowances are skipped; submitted transactions are
        awaited internally.
        """
        await self._client.setup_trading_approvals()


async def _main():
    # Read-only smoke test: exercises health, balances, order book, and
    # trade history for the wallet configured via POLYGON_PRIVATE_KEY.
    load_dotenv()
    client = await OrderBookClient.create()

    print(f"wallet:        {client._client.wallet}")
    print(f"test_connection: {await client.test_connection()}")
    print(f"server_time:   {client.get_server_time().isoformat()}")

    #usdc = await client.get_usdc_balance()
#    print(f"usdc_balance:  {usdc:.6f}")

    onchain = await client.get_onchain_usdc_balance()
    print(f"onchain_usdc:  {onchain:.6f}")

    keys = await client.get_api_keys()
    print(f"api_keys:      {len(keys['api_keys'])} key(s)")

    orders = await client.get_active_orders()
    print(f"active_orders: {len(orders)}")

    trades = await client.get_trade_history(limit=5)
    print(f"trades:        {len(trades)} (showing up to 5)")
    for trade in trades:
        print(
            f"  - {trade.side} {trade.size} @ {trade.price} "
            f"({trade.matched_at.isoformat()})"
        )


if __name__ == "__main__":
    asyncio.run(_main())
