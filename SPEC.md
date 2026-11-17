# Polybot — Specification

## Project Summary

Polybot is a Polymarket prediction market trading assistant. It provides a multi-layer architecture for market data ingestion, analysis, and automated trading on the Polymarket CLOB (Central Limit Order Book) exchange.

**Current Phase**: Crawl (MVP) — ingest-to-screening pipeline operational, trading execution stubbed.

---

## Architecture Overview

```
┌──────────────────────────────────────────────────────────────────┐
│                       Orchestrator                                │
│  dispatch: Valkey consume → Clerk → scores → DB                   │
├─────────────────────────────┬────────────────────────────────────┤
│      monitor/                │            agents/                 │
│  (deterministic, periodic)   │  (call-and-die, Atomic Agents)     │
│  market_watch.py  discovery  │  clerk.py    relevance scoring     │
│  market_sync.py   refresh    │  scout.py    market screening      │
│  tag_sync.py      tags       │  plumber.py  watchlist/ch/thresh   │
│  sub_discovery.py channels   │                                    │
├──────────────────────────────┴───────────────────────────────────┤
│   guardrails/         (deterministic hook, never an LLM)          │
├─────────────────────────────┬────────────────────────────────────┤
│   trading/ (stubbed)         │           storage/                 │
│   order_manager.py           │  TimescaleDB — 15 tables           │
│   position_tracker.py        │  ingest / markets / ops / trading  │
├──────────────────────────────┴───────────────────────────────────┤
│   services/           market, plumber, data_ingest, guardrails    │
├──────────────────────────────────────────────────────────────────┤
│   platform/           market_data_client, orderbook_client,       │
│                        websocket_client (polymarket py-sdk)       │
├──────────────────────────────────────────────────────────────────┤
│   ingest/             Valkey consumer group → async queue         │
└──────────────────────────────────────────────────────────────────┘
```

---

## Platform Layer (COMPLETE)

The platform layer wraps the Polymarket py-sdk (`polymarket` package, beta). All clients use `AsyncPublicClient` for typed, paginated access to Gamma and Data APIs.

### 1. Market Data Client (`src/platform/market_data_client.py`)

`MarketDataClient` wraps `polymarket.AsyncPublicClient` and provides access to all public API surfaces. No authentication required.

| Capability | Description |
|---|---|
| Events | List, get by ID/slug, paginated fetch with liquidity/volume/tag filters, streaming iterator |
| Markets | List, get by ID/slug, CLOB-filtered, token resolution, by parent event |
| Tags | List (paginated), exhaustive offset pagination (~6.7k tags), single tag by ID |
| Search | Multi-type search (events, markets, tags, profiles) |
| Positions | Current and closed positions with filtering (market, event, size, redeemable/mergeable, sort) |
| Trade History | Filtered trade history (market, event, user, side, cash/token threshold) |
| Activity Feed | Full wallet activity (trades, splits, merges, redeems, rewards, conversions) with time range |
| Holder Analysis | Token holder distribution per market |
| Portfolio Value | Current portfolio valuation, optionally scoped to specific markets |
| PnL Timeseries | Profit/loss over time with configurable period (all/1m/1w/1d) and frequency (1h/3h/12h/1d) |
| User Metrics | Profit and volume metrics over time windows (1d/7d/30d/all) |
| Leaderboard | User ranking and top traders by profit or volume |
| Open Interest | Market-level open interest data |
| Live Volume | Real-time event volume tracking |
| Series | Recurring event series |
| Comments | Social comment feed per entity |
| Health Check | Connection test against data API |

### 2. Order Book Client (`src/platform/orderbook_client.py`)

`OrderBookClient` wraps public CLOB read operations. No wallet required.

| Capability | Description |
|---|---|
| Order Book | Full order book, midpoint price, best bid/ask, spread |
| Trade History | Public trade history (by market, token, time range) |

Wallet-scoped reads (balances, credentials, "my" active orders) live in `trading/order_manager.py`.

### 3. WebSocket Client (`src/platform/websocket_client.py`)

WebSocket client for real-time streaming. Supports three socket types:

| Socket Type | Events | Auth Required |
|---|---|---|
| Market Socket | Order book snapshots, price changes, tick size changes, last trade price | No |
| User Socket | Personal order lifecycle events, trade executions | Yes (ApiCreds) |
| Live Data Socket | Market-wide trades, orders, price changes, comments, reactions | Partial |

Features: automatic reconnection via lomond.persist(), synchronous and async subscription methods, background thread support, context manager for cleanup.

**Note**: The WebSocket client exists but is not yet wired into the monitor layer — the monitor currently uses REST polling via Gamma instead.

---

## Ingest Layer (COMPLETE)

### Ingestor (`src/ingest/ingestor.py`)

Valkey (Redis-compatible) stream consumer using consumer groups for at-least-once delivery.

| Feature | Description |
|---|---|
| Consumer Groups | One group per stream, multiple consumers for parallelism |
| Pending Reclaim | Reclaims unacknowledged messages on restart |
| Async Queue | Forwards decoded items to shared `asyncio.Queue` |
| ACK Strategy | ACK only after successful enqueue — unacknowledged items stay in PEL |
| Error Handling | Dropped items left un-ACKed for redelivery; connection errors trigger backoff |

---

## Monitor Layer (COMPLETE)

Deterministic, periodic jobs that decide *when* agents should run. Code decides WHEN, agents decide WHAT.

### Market Watch (`src/monitor/market_watch.py`)

Periodic Gamma discovery scan (2x/day):
1. Streams active events from Gamma with liquidity/volume/tag filters
2. Applies deterministic gates (configurable in `config.toml` `[markets]`)
3. Upserts qualifying markets + parent events + tags (bottom-up population)
4. Hands unscreened markets to Scout for LLM screening
5. Writes screening verdicts back to `markets` table

### Market Sync (`src/monitor/market_sync.py`)

Metric refresh job (15-30min cadence):
1. Re-queries existing DB markets against Gamma for updated metrics
2. Detects gate-crossings (liquidity/volume/resolution changes)
3. Flags markets for rescreening by resetting `screened` to NULL
4. Handles volume deltas (2x factor), liquidity gate-crossings, and newly-resolved markets

### Tag Sync (`src/monitor/tag_sync.py`)

Bulk fetches the Polymarket tag catalog (~6.7k tags) and upserts into the `tags` table for Clerk's tag-first pre-filter.

### Subscription Discovery (`src/monitor/sub_discovery.py`)

Scans Valkey for new scraper channels matching `stream_prefix`, hands new channels to Plumber for tag matching and provisioning.

---

## Agent Layer (3 of 6 roles implemented)

All agents follow the call-and-die pattern. No agent is ever a persistent process. Each uses Atomic Agents (`SystemPromptGenerator` + `BaseIOSchema` contracts).

### Clerk — Relevance Scoring (`src/agents/clerk.py`)

| Attribute | Value |
|---|---|
| Model | Qwen3.5-4B (self-hosted, llama.cpp) |
| Trigger | Per data item, after tag-first pre-filter finds candidate markets |
| Input | `ClerkInput`: item content, author signals, candidate markets with shared tags |
| Output | `ClerkOutput`: zero or more `MarketMatch` scores (0.0–1.0) with rationales |
| Persistence | `data_item_market_scores` table |

Uses tag-first pre-filter ([[idea-002-tag-first-clerk-filtering]]): only scores against markets whose `tag_ids` overlap with the item's subscription channel tags. PostgreSQL array overlap (`&&`) operator.

### Scout — Market Screening (`src/agents/scout.py`)

| Attribute | Value |
|---|---|
| Model | Qwen3.5-4B (self-hosted, same server as Clerk) |
| Trigger | Per qualifying market during discovery scan |
| Input | `ScoutInput`: market question, tags, liquidity, volume, age, active watch tags |
| Output | `ScoutOutput`: relevance score (0.0–1.0), confidence, flagged reasons, rationale |
| Pre-filter | Deterministic gates from `market_service.passes_gates()` — never calls LLM if gates fail |
| Persistence | `markets` table screening columns |

### Plumber — Watchlist, Channel, Threshold Management (`src/agents/plumber.py`)

| Attribute | Value |
|---|---|
| Model | MiniMax M3 (cloud) |
| Trigger | Invoked by orchestrator for one of three task types |
| Tasks | `decide_watch` — watch/reject/defer a screened market; `decide_channel` — tag-match and provision a new scraper channel; `review_threshold` — tune per-market similarity thresholds |
| Guardrails | Daily caps on channel creation (5) and modifications (10), watchlist max (50) |
| Persistence | `agent_runs` → `plumber_actions` → `watchlist` / `thresholds` / `subscriptions` |

### Contracts (`src/agents/contracts.py`)

All agent I/O schemas defined as Pydantic `BaseIOSchema` subclasses:
- `ClerkInput`, `ClerkOutput`, `MarketMatch`, `MarketCandidate`
- `ScoutInput`, `ScoutOutput`
- `PlumberWatchInput`, `PlumberWatchDecision`
- `PlumberChannelInput`, `PlumberChannelDecision`, `CandidateTag`
- `PlumberThresholdInput`, `PlumberThresholdAdjustment`

### Model Clients (`src/agents/models/`)

- **QwenClient** (`qwen.py`) — self-hosted llama.cpp, OpenAI-compatible API
- **MinimaxClient** (`minimax.py`) — MiniMax M3, instructor + MD_JSON mode
- **DeepSeekClient** (`deepseek.py`) — DeepSeek, for future Trade Advisor/Steward

---

## Services Layer (COMPLETE)

Stateless business logic and persistence operations. Uses SQLAlchemy Core + asyncpg (no ORM).

### Market Service (`src/services/market_service.py`)

- `passes_gates()` — Deterministic pre-filter shared by monitor jobs and Scout
- `upsert_tags()`, `upsert_event()`, `upsert_market()` — Bulk upsert helpers
- `write_screening_result()` — Write Scout verdict to markets row
- `get_markets_for_refresh()` — Query markets needing metric refresh

### Plumber Service (`src/services/plumber_service.py`)

Transaction-ordered persistence chain for Plumber decisions:
- `create_agent_run()` → `apply_watch()` / `apply_unwatch()` / `apply_channel_decision()` / `apply_threshold_tune()`
- Before/after state snapshots captured in `plumber_actions` JSONB columns
- Deduplication: skips re-watch of already-active markets
- Guardrail enforcement inline during write

### Data Ingest Service (`src/services/data_ingest_service.py`)

- `insert_data_item()` — Idempotent insert of stream payloads into `data_items`
- `insert_scores()` — Bulk insert Clerk scores into `data_item_market_scores`
- `get_active_channels()` — Resolve active subscriptions at startup
- `resolve_market_candidates()` — Tag-first pre-filter (PostgreSQL `&&` overlap)

### Guardrails Service (`src/services/guardrails.py`)

Deterministic cap enforcement, called inline by Plumber before any mutation:
- `channel_creation_allowed()` — Max 5 new channels/day
- `channel_modification_allowed()` — Max 10 modifications/day
- `watchlist_space_available()` — Max 50 active watched markets
- Caps reset daily at midnight UTC, tracked via `plumber_actions` rows

---

## Storage Layer (COMPLETE)

TimescaleDB (pg18) via Docker Compose. SQLAlchemy Core (no ORM), async engine via asyncpg.

### Schema (15 tables)

**Ingest subsystem**:
- `tags` — Polymarket tag registry (numeric ID primary key)
- `subscriptions` — Valkey scraper channel mirror (channel_name, status, tag_ids)
- `data_items` — Ingested content rows (hypertable on `fetched_at`, pgvector embedding)
- `data_item_market_scores` — Clerk's per-market relevance scores (composite PK)

**Markets subsystem**:
- `series` — Recurring event templates
- `events` — Polymarket events (parent of markets, carries tag_ids)
- `markets` — Gamma-mirrored market rows + Scout screening output columns
- `watchlist` — Append-only activation log (latest row per market_id = current status)

**Operations subsystem**:
- `agent_runs` — Audit parent for Plumber invocations (role, trigger, model, tokens)
- `plumber_actions` — One row per discrete Plumber decision (polymorphic target)
- `thresholds` — Live, mutable per-market data_similarity_threshold values
- `signals` — Guardrails-owned threshold-crossing log

**Trading subsystem** (tables defined, not yet populated):
- `positions` — Position aggregate (open/closed_early/resolved, net PnL)
- `broker_actions` — Broker deliberation record (bull/bear case, confidence)
- `trade_decisions` — Verdict + target + provenance (enter/add/reduce/exit/pass)
- `orders` — Fire-and-forget execution records

---

## Orchestrator (`src/orchestrator.py`)

### Consumer Loop

The main `consume()` coroutine runs an async consumer loop:
1. Dequeues `StreamItem` from shared `asyncio.Queue` (fed by N ingestor instances)
2. Resolves subscription from channel name
3. Persists raw `data_item` (idempotent on message_id)
4. Runs tag-first pre-filter → resolves candidate markets
5. Invokes Clerk → persists scores
6. Semaphore-gated concurrency (`MAX_CONCURRENT_CLERK = 1`)

### Market Run

`market_run()` is the entry point for the market discovery scan — delegates to `monitor/market_watch.py`.

---

## Configuration (`src/config/`)

TOML-based configuration with typed dataclasses:

| Section | Purpose |
|---|---|
| `[valkey]` | Stream prefix, group name, block/count settings |
| `[markets]` | Discovery gates (min liquidity, volume, age, tag allowlist/blocklist), watchlist cap, Clerk candidate cap |
| `[discovery]` | Scan interval, inactivity threshold, sample content count |
| `[agents.clerk]` | Discard threshold, tag pre-filter toggle |
| `[agents.plumber]` | Daily channel creation/modification caps |
| `[models.qwen]` | Self-hosted LLM (model name, max_tokens, thinking toggle) |
| `[models.minimax]` | MiniMax M3 API (api_base, model) |
| `[models.deepseek]` | DeepSeek API (api_base, model) |

---

## Trading Layer (STUBBED)

### Order Manager (`src/trading/order_manager.py`)

**Status**: Stub — empty file.

**Planned scope**: Order creation, validation, lifecycle tracking, wallet-scoped CLOB operations (balances, credentials, active orders), guardrail enforcement before any write.

### Position Tracker (`src/trading/position_tracker.py`)

**Status**: Stub — empty file.

**Planned scope**: Real-time position tracking, P&L calculation, exposure monitoring, steward check-in history.

---

## Dependencies

| Package | Purpose |
|---|---|
| `polymarket` (py-sdk, beta) | Polymarket API client (AsyncPublicClient) |
| `atomic-agents >= 2.8.1` | Agent framework (SystemPromptGenerator, BaseIOSchema) |
| `python-dotenv >= 1.2.5` | Environment variable loading |
| `httpx` | HTTP client for uncovered API endpoints |
| `sqlalchemy[asyncio]` | Database ORM/Core (async) |
| `asyncpg` | PostgreSQL async driver |
| `pgvector` | Vector embeddings in PostgreSQL |
| `redis` (redis-py, async) | Valkey stream consumer |
| `web3 >= 7.14.0` | Polygon blockchain interaction |

Python >= 3.12 required.

---

## Environment Variables

| Variable | Required | Purpose |
|---|---|---|
| `DB_USER`, `DB_PASSWORD`, `DB_HOST`, `DB_PORT`, `DB_NAME` | Yes | TimescaleDB connection |
| `VALKEY_HOST`, `VALKEY_PORT` | Yes | Valkey stream connection |
| `LLAMA_HOST`, `LLAMA_PORT` | Yes | Self-hosted llama.cpp server |
| `POLYGON_PRIVATE_KEY` | For trading | Wallet private key for CLOB operations |
| `POLYGON_RPC_URL` | Optional | Custom RPC endpoint |
| `MINIMAX_API_KEY` | For Plumber | MiniMax API authentication |
| `DEEPSEEK_API_KEY` | For trading agents | DeepSeek API authentication |

---

## What's Deferred

- **Trade execution** — order_manager and position_tracker stubbed
- **Trade Advisor / Position Steward** — DeepSeek-tier agents not yet built
- **Arbitrage scanner** — ruled out
- **Redis / ChromaDB** — cache and vector store
- **Self-hosted model fine-tuning** — dataset under construction, fine-tune later
- **Adaptive polling frequency** — fixed cadence for MVP
- **WebSocket in monitor** — REST polling used instead; WebSocket client exists but not wired
