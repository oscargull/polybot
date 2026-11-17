"""SQLAlchemy Core table definitions for the Polybot schema.

All tables are plain ``Table`` objects on one shared ``MetaData`` instance —
no ORM classes, no ``relationship()`` mappings (see Database_Spec.md,
"Implementation: SQLAlchemy Core, Not ORM").  Translation between these
rows and the typed agent I/O objects in ``agents/contracts.py`` is explicit.

Tables are grouped by the spec's subsystem boundaries (ingest / markets /
operations / trading) and ordered for readability; because every foreign key
is string-based, definition order does not affect resolution.

Timescale-specific concerns (``create_hypertable``, compression / retention
policies) are deliberately NOT encoded here — they belong in raw-SQL Alembic
migrations applied after the base tables exist.
"""
from __future__ import annotations

from sqlalchemy import (
    Boolean,
    Column,
    DateTime,
    Float,
    ForeignKey,
    Integer,
    MetaData,
    String,
    UniqueConstraint,
    Text,
    Table,
    func,
)
from sqlalchemy.dialects.postgresql import ARRAY, JSONB

from pgvector.sqlalchemy import Vector

metadata = MetaData()
# ──────────────────────────────────────────────────────────────────────────
# Ingest subsystem
# ──────────────────────────────────────────────────────────────────────────

tags = Table(
    "tags",
    metadata,
    # Polymarket's numeric tag_id — the durable identifier, never the slug.
    Column("id", Integer, primary_key=True),
    Column("slug", String, nullable=True),
    Column("label", String, nullable=True),
    Column("synced_at", DateTime(timezone=True), server_default=func.now()),
    comment="Polymarket tag registry; slug is display-only, join via numeric id.",
)
subscriptions = Table(
    "subscriptions",
    metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("channel_name", String, nullable=False, unique=True),
    Column("status", String, nullable=False, default="active"),  # active/inactive
    Column("created_by", String, nullable=False, default="manual"),  # agent_run_id or 'manual'
    Column(
        "created_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
    Column("last_synced_at", DateTime(timezone=True), nullable=True),
    # Polybot's own view of expected topics for this channel.
    Column("tag_ids", ARRAY(Integer), nullable=True),
    comment="Thin mirror of a Valkey scraper channel; config history lives in plumber_actions.",
)
data_items = Table(
    "data_items",
    metadata,
    # Valkey stream entry id — already unique and time-ordered.
    Column("id", String, primary_key=True),
    Column("source", String, nullable=False),  # twitter/reddit/telegram
    Column("content", Text, nullable=False),
    Column("author", String, nullable=True),
    Column("url", String, nullable=True),
    # Timescale hypertable partition key (see migration).
    Column("fetched_at", DateTime(timezone=True), nullable=False),
    Column("timestamp", DateTime(timezone=True), nullable=True),  # platform's original post time
    Column("lang", String, nullable=True),
    Column("embedding", Vector(768), nullable=True),
    Column("embedding_model", String, nullable=True),
    Column("relevance_score", Float, nullable=True),
    Column("author_followers", Integer, nullable=True),
    Column("author_account_age_days", Integer, nullable=True),
    Column("engagement_score", Float, nullable=True),
    Column("has_media", Boolean, nullable=False, default=False),
    Column("discarded", Boolean, nullable=False, default=False),
    # Full platform blob, audit-only, never queried by logic.
    Column("raw_metadata", JSONB, nullable=True),
    Column(
        "subscription_id",
        Integer,
        ForeignKey("subscriptions.id"),
        nullable=False,
    ),
    comment="Disposable ingested content; hypertable on fetched_at, pgvector embeddings.",
)
data_item_market_scores = Table(
    "data_item_market_scores",
    metadata,
    # Clerk's relevance judgment of one DataItem against one Market.
    # Composite PK: one item can score against several markets.
    Column(
        "dataitem_id",
        String,
        ForeignKey("data_items.id"),
        primary_key=True,
    ),
    Column(
        "market_id",
        String,
        ForeignKey("markets.id"),
        primary_key=True,
    ),
    Column("score", Float, nullable=False),
    Column("rationale", Text, nullable=True),  # only for ambiguous/edge cases
    Column(
        "scored_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
    Column("matched_tag_ids", ARRAY(Integer), nullable=True),
    comment="Many-to-many join: Clerk's per-market relevance score for an item.",
)
# ──────────────────────────────────────────────────────────────────────────
# Markets subsystem
# ──────────────────────────────────────────────────────────────────────────

series = Table(
    "series",
    metadata,
    Column("id", String, primary_key=True),  # Polymarket series id
    Column("slug", String, nullable=True),
    Column("title", String, nullable=True),
    Column("active", Boolean, nullable=False, default=True),
    Column("last_synced_at", DateTime(timezone=True), nullable=True),
    comment="Recurring event template (e.g. weekly Fed decision).",
)
events = Table(
    "events",
    metadata,
    Column("id", String, primary_key=True),  # Polymarket event id
    Column(
        "series_id",
        String,
        ForeignKey("series.id"),
        nullable=True,
    ),
    Column("tag_ids", ARRAY(Integer), nullable=True),
    Column("slug", String, nullable=True),
    Column("title", String, nullable=True),
    Column("active", Boolean, nullable=False, default=True),
    Column("start_date", DateTime(timezone=True), nullable=True),
    Column("end_date", DateTime(timezone=True), nullable=True),
    Column("last_synced_at", DateTime(timezone=True), nullable=True),
    comment="Polymarket event — parent of one or more markets.",
)
markets = Table(
    "markets",
    metadata,
    Column("id", String, primary_key=True),  # Polymarket market id
    Column("tag_ids", ARRAY(Integer), nullable=True),
    Column(
        "event_id",
        String,
        ForeignKey("events.id"),
        nullable=True,
    ),
    Column("slug", String, nullable=True),
    Column("question", Text, nullable=True),
    # Live-synced for Scout's deterministic gating.
    Column("liquidity", Float, nullable=True),
    Column("volume_24h", Float, nullable=True),
    Column("end_date", DateTime(timezone=True), nullable=True),
    Column("created_date", DateTime(timezone=True), nullable=True),
    Column("resolved", Boolean, nullable=False, default=False),
    Column("last_synced_at", DateTime(timezone=True), nullable=True),
    # Scout's screening output.
    Column("screened", Boolean, nullable=True),  # null=not yet screened
    Column("screened_at", DateTime(timezone=True), nullable=True),
    Column("screen_relevance_score", Float, nullable=True),
    # e.g. novel_topic_no_history, high_similarity_to_active_watch
    Column("screen_flagged_reasons", ARRAY(String), nullable=True),
    Column("screen_confidence", Float, nullable=True),
    comment="Gamma-mirrored platform truth + Scout screening output.",
)
watchlist = Table(
    "watchlist",
    metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column(
        "market_id",
        String,
        ForeignKey("markets.id"),
        nullable=False,
    ),
    Column("status", Boolean, nullable=False),  # true=activated, false=deactivated
    Column(
        "timestamp",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
    Column(
        "action_id",
        Integer,
        ForeignKey("plumber_actions.id"),
        nullable=False,
    ),
    # Frozen snapshots at decision time so they never go stale.
    Column("total_volume", Float, nullable=True),
    Column("volume_24h", Float, nullable=True),
    Column("liquidity", Float, nullable=True),
    # Frozen snapshot of the data_similarity_threshold set at watch time.
    # The authoritative live value lives in the thresholds table
    # (target_type='market', target_id=market_id, direction='above').
    Column("data_similarity_threshold", Float, nullable=True),
    comment="Append-only activation log; current state = latest row per market_id.",
)
# ──────────────────────────────────────────────────────────────────────────
# Operations subsystem
# ──────────────────────────────────────────────────────────────────────────

agent_runs = Table(
    "agent_runs",
    metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("agent_role", String, nullable=False),  # plumber / broker
    Column("trigger_type", String, nullable=False),  # signal / scheduled / manual
    # Populated when trigger_type='signal'.
    Column(
        "triggered_by_signal_id",
        Integer,
        ForeignKey("signals.id"),
        nullable=True,
    ),
    Column("timestamp", DateTime(timezone=True), nullable=True),
    Column("model_used", String, nullable=True),
    Column("cost_estimate", Float, nullable=True),
    Column("token_usage", Float, nullable=True),
    Column("tool_call_count", Integer, nullable=True),
    Column(
        "created_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
    comment="Thin audit parent for Plumber/Broker invocations only (Clerk/Scout excluded).",
)
plumber_actions = Table(
    "plumber_actions",
    metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column(
        "agent_run_id",
        Integer,
        ForeignKey("agent_runs.id"),
        nullable=False,
    ),
    # watchlist_add / watchlist_remove / subscription_create / subscription_modify / threshold_tune
    Column("action_type", String, nullable=False),
    # market / subscription / threshold
    Column("target_type", String, nullable=False),
    # Polymorphic — market id (string) or threshold id (int), etc.
    Column("target_id", String, nullable=False),
    Column("before_state", JSONB, nullable=True),
    Column("after_state", JSONB, nullable=True),
    Column("rationale", Text, nullable=True),
    Column(
        "timestamp",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
    comment="One row per discrete Plumber decision; polymorphic target_type/target_id.",
)
thresholds = Table(
    "thresholds",
    metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("target_type", String, nullable=False),  # market / position
    # Polymorphic target — market id (string) or position id (int).
    Column("target_id", String, nullable=False),
    Column("threshold_value", Float, nullable=False),
    Column("direction", String, nullable=False),  # above / below
    UniqueConstraint(
        "target_type", "target_id",
        name="thresholds_target_type_target_id_key",
    ),
    Column(
        "last_modified_by",
        Integer,
        ForeignKey("plumber_actions.id"),
        nullable=True,
    ),
    Column("last_modified_at", DateTime(timezone=True), nullable=True),
    Column(
        "created_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
    comment="Live, mutable current-value entity that Plumber tunes.",
)
signals = Table(
    "signals",
    metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("signal_type", String, nullable=False),  # price_threshold / position_anomaly
    Column(
        "threshold_id",
        Integer,
        ForeignKey("thresholds.id"),
        nullable=False,
    ),
    Column(
        "created_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
    comment="Guardrails-owned occurrence log: a threshold was crossed.",
)
# ──────────────────────────────────────────────────────────────────────────
# Trading subsystem
# ──────────────────────────────────────────────────────────────────────────

positions = Table(
    "positions",
    metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column(
        "market_id",
        String,
        ForeignKey("markets.id"),
        nullable=False,
    ),
    Column("status", String, nullable=False, default="open"),  # open / closed_early / resolved
    Column("net_pnl", Float, nullable=True),  # realized, signed — derived from filled orders
    Column("total_exposure", Float, nullable=True),  # current $ in position
    Column(
        "opened_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
    Column("closed_at", DateTime(timezone=True), nullable=True),
    comment="Owning aggregate above Order/TradeDecision; status is explicit, not derived.",
)
broker_actions = Table(
    "broker_actions",
    metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column(
        "agent_run_id",
        Integer,
        ForeignKey("agent_runs.id"),
        nullable=False,
    ),
    Column("mode", String, nullable=False),  # desk (fresh) / floor (existing position)
    Column("rationale", Text, nullable=True),
    Column("bull_case", Text, nullable=True),  # nullable — floor mode may skip
    Column("bear_case", Text, nullable=True),
    Column("confidence", Float, nullable=True),
    Column("external_query", JSONB, nullable=True),  # on-demand sanity-check fetches
    Column(
        "timestamp",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
    comment="Broker's deliberation record (the thinking), not the verdict.",
)
trade_decisions = Table(
    "trade_decisions",
    metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column(
        "market_id",
        String,
        ForeignKey("markets.id"),
        nullable=False,
    ),
    # Null only on fresh entry before a Position exists.
    Column(
        "position_id",
        Integer,
        ForeignKey("positions.id"),
        nullable=True,
    ),
    Column(
        "broker_action_id",
        Integer,
        ForeignKey("broker_actions.id"),
        nullable=False,
    ),
    # Loose provenance breadcrumb (JSONB array of dataitem ids), not a join table.
    Column("data_item_ids", JSONB, nullable=True),
    Column("action_type", String, nullable=False),  # enter / add / reduce / exit / pass
    Column("intended_size", Float, nullable=True),  # nullable when action_type='pass'
    Column("rationale", Text, nullable=True),
    Column(
        "timestamp",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
    comment="Verdict + target + provenance; passes are logged, not discarded.",
)
orders = Table(
    "orders",
    metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    # Nullable if the decision was 'pass'.
    Column(
        "trade_decision_id",
        Integer,
        ForeignKey("trade_decisions.id"),
        nullable=True,
    ),
    # Denormalized for hot-path query convenience.
    Column(
        "market_id",
        String,
        ForeignKey("markets.id"),
        nullable=False,
    ),
    Column(
        "position_id",
        Integer,
        ForeignKey("positions.id"),
        nullable=False,
    ),
    Column("fill_price", Float, nullable=True),  # nullable until filled
    Column("filled_size", Float, nullable=True),  # nullable/0 until filled
    Column(
        "placed_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
    Column("filled_at", DateTime(timezone=True), nullable=True),
    comment="Fire-and-forget execution record; no status field by design.",
)
# ──────────────────────────────────────────────────────────────────────────
# Placeholder
# ──────────────────────────────────────────────────────────────────────────
# TopicDigest (Timescale continuous aggregate) — intentionally not defined
# here. Per Database_Spec.md it is "not yet finalized" and is created via a
# raw-SQL migration once its shape settles.
__all__ = [
    "metadata",
    # ingest
    "tags",
    "subscriptions",
    "data_items",
    "data_item_market_scores",
    # markets
    "series",
    "events",
    "markets",
    "watchlist",
    # operations
    "agent_runs",
    "plumber_actions",
    "thresholds",
    "signals",
    # trading
    "positions",
    "broker_actions",
    "trade_decisions",
    "orders",
]
