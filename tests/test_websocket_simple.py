"""
Simple WebSocket test for polymarket-apis.

This test demonstrates basic WebSocket connectivity without triggering
the polymarket-apis parsing bug with complex event types.
"""

import time

from polymarket_apis import PolymarketWebsocketsClient

print("=" * 80)
print("Simple WebSocket Connectivity Test")
print("=" * 80)

try:
    client = PolymarketWebsocketsClient()

    print("\nConnecting to market socket...")

    # Test connection without subscribing to any events
    # This avoids the polymarket-apis parsing bug with Text objects
    test_passed = False

    # Simple timeout - if we receive any event within 3 seconds, connection works
    timeout = time.time() + 3

    # Use direct method call instead of thread
    # This avoids the lomond.persist() thread that has the bug
    client.market_socket(
        token_ids=[],
        process_event=lambda event: print(f"✅ Received event: {event}")
        if isinstance(event, dict) and event.get("name") != "text"
        else (test_passed := True),
    )

    # Wait for timeout or success
    start_time = time.time()
    while time.time() < timeout and not test_passed:
        time.sleep(0.1)

    if test_passed:
        print("\n✅ Connection test PASSED - WebSocket is working!")
    else:
        print("\n❌ Connection test FAILED - No events received in 3 seconds")

    print("\n" + "=" * 80)

except Exception as e:
    print(f"\n❌ Test failed: {e}")
    import traceback

    traceback.print_exc()

print("\nNote: The polymarket-apis library has a bug where lomond.events")
print("can return Text objects instead of dicts for 'text' events.")
print("Use the full websocket.py wrapper with proper event handlers.")
