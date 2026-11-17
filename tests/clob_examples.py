"""
Simple CLOB Client Usage Examples

Run this file to see how to use the ClobClient wrapper.
Make sure to set up your .env file first (copy from .env.example).
"""

import os
from dotenv import load_dotenv
from src.data.clob_client import ClobClient
from polymarket_apis import OrderType

load_dotenv()


def example_1_basic_setup():
    """Example 1: Basic client initialization and health check."""
    print("\n" + "=" * 60)
    print("Example 1: Basic Setup")
    print("=" * 60)

    # Initialize client (reads from env vars)
    client = ClobClient()

    # Test connection
    client.test_connection()

    # Check balances
    usdc_balance = client.get_usdc_balance()
    print(f"USDC Balance: ${usdc_balance:.2f}")

    # Get server time
    server_time = client.get_server_time()
    print(f"Server Time: {server_time}")


def example_2_market_queries():
    """Example 2: Query market data and order books."""
    print("\n" + "=" * 60)
    print("Example 2: Market Queries")
    print("=" * 60)

    client = ClobClient()

    # Example token ID (Yes token for a Fed rate cut market)
    # gotcha: Token IDs are large integers encoded as strings
    token_id = (
        "15353185604353847122370324954202969073036867278400776447048296624042585335546"
    )

    # Get order book
    book = client.get_order_book(token_id)
    print(f"\nOrder Book for {token_id}:")
    print(f"  Bids: {len(book.bids)} levels")
    print(f"  Asks: {len(book.asks)} levels")

    if book.bids:
        print(f"  Best Bid: ${book.bids[0].price}")
    if book.asks:
        print(f"  Best Ask: ${book.asks[0].price}")

    # Get midpoint and spread
    midpoint = client.get_midpoint_price(token_id)
    spread = client.get_spread(token_id)
    print(f"  Midpoint: ${midpoint:.4f}")
    print(f"  Spread: {spread:.4f}")

    # Get best bid/ask
    best_bid, best_ask = client.get_best_bid_ask(token_id)
    print(f"  Best Bid/Ask: ${best_bid:.4f} / ${best_ask:.4f}")


def example_3_order_management():
    """Example 3: Managing orders."""
    print("\n" + "=" * 60)
    print("Example 3: Order Management")
    print("=" * 60)

    client = ClobClient()

    # Get all active orders
    orders = client.get_active_orders()
    print(f"\nActive Orders: {len(orders)}")

    for order in orders[:5]:  # Show first 5
        print(f"  - {order.side} {order.original_size} @ ${order.price}")
        print(f"    Order ID: {order.order_id}")
        print(f"    Token ID: {order.token_id}")
        print(f"    Remaining: {order.remaining_size}")
        print()

    # Cancel a specific order (if any exist)
    if orders:
        print("Note: Uncomment the line below to cancel an order:")
        print(f"  # client.cancel_order('{orders[0].order_id}')")

    # Cancel all orders
    print("\nNote: Uncomment the line below to cancel ALL orders:")
    print("  # client.cancel_all_orders()")


def example_4_create_limit_order():
    """
    Example 4: Creating a limit order.

    WARNING: This will execute a real trade if uncommented!
    Only run on testnet or with small amounts on mainnet.
    """
    print("\n" + "=" * 60)
    print("Example 4: Create Limit Order")
    print("=" * 60)

    client = ClobClient()

    # Example parameters
    token_id = (
        "15353185604353847122370324954202969073036867278400776447048296624042585335546"
    )
    side = "BUY"  # or "SELL"
    price = 0.30  # 30 cents per share
    size = 10.0  # 10 shares

    print(f"\nOrder Details:")
    print(f"  Token ID: {token_id}")
    print(f"  Side: {side}")
    print(f"  Price: ${price}")
    print(f"  Size: {size} shares")
    print(f"  Total: ${price * size:.2f}")

    print("\nNote: Uncomment the lines below to execute this order:")
    print("  # response = client.create_limit_order(")
    print(f"  #     token_id='{token_id}',")
    print(f"  #     side='{side}',")
    print(f"  #     price={price},")
    print(f"  #     size={size},")
    print("  # )")
    print("  # print(f'Order Response: {response}')")


def example_5_create_market_order():
    """
    Example 5: Creating a market order.

    WARNING: This will execute immediately at current market price!
    Only run on testnet or with small amounts on mainnet.
    """
    print("\n" + "=" * 60)
    print("Example 5: Create Market Order")
    print("=" * 60)

    client = ClobClient()

    # Example parameters
    token_id = (
        "15353185604353847122370324954202969073036867278400776447048296624042585335546"
    )
    side = "BUY"  # or "SELL"
    amount = 10.0  # 10 shares

    print(f"\nOrder Details:")
    print(f"  Token ID: {token_id}")
    print(f"  Side: {side}")
    print(f"  Amount: {amount} shares")

    # Calculate estimated cost
    book = client.get_order_book(token_id)
    if side == "BUY" and book.asks:
        estimated_price = book.asks[0].price
    elif side == "SELL" and book.bids:
        estimated_price = book.bids[0].price
    else:
        estimated_price = 0.5  # Default assumption

    print(f"  Estimated Price: ${estimated_price:.4f}")
    print(f"  Estimated Cost: ${estimated_price * amount:.2f}")

    print("\nNote: Uncomment the lines below to execute this order:")
    print("  # response = client.create_market_order(")
    print(f"  #     token_id='{token_id}',")
    print(f"  #     side='{side}',")
    print(f"  #     amount={amount},")
    print("  # )")
    print("  # print(f'Order Response: {response}')")


def example_6_trade_history():
    """Example 6: Getting trade history."""
    print("\n" + "=" * 60)
    print("Example 6: Trade History")
    print("=" * 60)

    client = ClobClient()

    # Get all trades for your account
    trades = client.get_trade_history()

    print(f"\nTotal Trades: {len(trades)}")

    # Show recent trades
    for trade in trades[:10]:
        print(f"\n  Trade ID: {trade.trade_id}")
        print(f"  Side: {trade.side}")
        print(f"  Price: ${trade.price}")
        print(f"  Size: {trade.size}")
        print(f"  Timestamp: {trade.timestamp}")
        print(f"  Maker: {trade.maker}")


def example_7_blockchain_approvals():
    """
    Example 7: Setting up blockchain approvals.

    This is required before trading on the CLOB.
    Only needs to be done once per wallet.

    WARNING: This spends gas (POL)!
    """
    print("\n" + "=" * 60)
    print("Example 7: Blockchain Approvals (One-time Setup)")
    print("=" * 60)

    client = ClobClient()

    print("\n⚠️  WARNING: This will send on-chain transactions!")
    print("   Only run if you understand the costs and implications.")
    print("\nThe following approvals will be set:")
    print("  1. USDC approval for exchange contract")
    print("  2. CTF approval for exchange contract")
    print("  3. USDC approval for neg-risk exchange (if applicable)")
    print("  4. CTF approval for neg-risk exchange (if applicable)")
    print("  5. USDC approval for neg-risk adapter (if applicable)")
    print("  6. CTF approval for neg-risk adapter (if applicable)")

    print("\nNote: Uncomment the line below to run approvals:")
    print("  # client.setup_all_approvals()")


def example_8_testnet_setup():
    """
    Example 8: Setting up client for testnet (Amoy).

    Use this for testing before deploying to mainnet.
    """
    print("\n" + "=" * 60)
    print("Example 8: Testnet Setup (Amoy)")
    print("=" * 60)

    # Initialize client for Amoy testnet
    client = ClobClient(chain_id=80002)  # Amoy testnet

    # Test connection
    client.test_connection()

    print(f"\nTestnet client initialized!")
    print(f"Chain ID: {client.chain_id}")
    print(f"Address: {client.address}")

    # Check balances
    usdc_balance = client.get_usdc_balance()
    print(f"USDC Balance: ${usdc_balance:.2f}")


# ========================================
# Run Examples
# ========================================

if __name__ == "__main__":
    print("\n" + "=" * 60)
    print("Polymarket CLOB Client Examples")
    print("=" * 60)

    # Check if env vars are set
    if not os.getenv("POLYGON_WALLET_PRIVATE_KEY"):
        print("\n❌ ERROR: POLYGON_WALLET_PRIVATE_KEY not set!")
        print("   Please copy .env.example to .env and set your private key.")
        exit(1)

    # Run examples
    example_1_basic_setup()
    # example_2_market_queries()
    # example_3_order_management()
    # example_4_create_limit_order()
    # example_5_create_market_order()
    # example_6_trade_history()
    # example_7_blockchain_approvals()
    # example_8_testnet_setup()

    print("\n" + "=" * 60)
    print("Examples complete!")
    print("=" * 60)
