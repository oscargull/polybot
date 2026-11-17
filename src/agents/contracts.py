from typing import Literal

from pydantic import Field
from atomic_agents.base.base_io_schema import BaseIOSchema


# ===========================================================================
# Clerk — item-to-market relevance scoring (Qwen, per data item)
# Output maps to the data_item_market_scores table.
# ===========================================================================

class MarketCandidate(BaseIOSchema):
    """A watched market that shares at least one tag with the incoming item's subscription."""
    market_id: str = Field(..., description="Polymarket market id")
    question: str = Field(..., description="Market question text")
    shared_tag_ids: list[str] = Field(
        ..., description="Tag ids shared between this market and the item's subscription"
    )


class ClerkInput(BaseIOSchema):
    """Input for the Clerk relevance-scoring inference call."""
    dataitem_id: str = Field(..., description="ID of the source stream item being scored")
    content: str = Field(..., description="Raw text content of the item")
    author: str = Field(..., description="Author/handle of the item")
    source: str = Field(..., description="Origin platform/channel of the item")
    author_followers: int | None = Field(None, description="Follower count, signal for author credibility")
    author_account_age_days: int | None = Field(None, description="Account age in days, signal for bot-likelihood")
    engagement_score: float | None = Field(None, description="Normalized engagement signal for this item")
    candidate_markets: list[MarketCandidate] = Field(
        ...,
        description="Watched markets sharing at least one tag with the item's subscription, with their questions and shared tag ids",
    )


class MarketMatch(BaseIOSchema):
    """Single scored market candidate for a given item."""
    market_id: str = Field(..., description="Candidate market's id, must come from candidate_markets")
    score: float = Field(..., description="Relevance score from 0.0 (irrelevant) to 1.0 (certain match)")
    rationale: str = Field(..., description="One short sentence justifying the score")
    matched_tag_ids: list[str] = Field(..., description="Which shared tags this content actually matched")


class ClerkOutput(BaseIOSchema):
    """Clerk's full response for one item: zero or more scored market matches."""
    dataitem_id: str = Field(..., description="Echoes the input item id for downstream join")
    matches: list[MarketMatch] = Field(..., description="Scored candidate markets, omitting clear non-matches")


# ===========================================================================
# Scout — market-discovery screening (Qwen, per qualifying market)
# Output maps to the screening columns on the markets table.
# ===========================================================================

class ScoutInput(BaseIOSchema):
    """Input for the Scout market-screening inference call."""
    market_id: str = Field(..., description="Polymarket market id being screened")
    question: str = Field(..., description="Market question text")
    tag_ids: list[str] = Field(..., description="Market's Polymarket tags")
    liquidity: float = Field(..., description="Current liquidity")
    volume_24h: float = Field(..., description="24-hour trading volume")
    age_days: float = Field(..., description="Market age in days since creation")
    resolved: bool = Field(..., description="Whether the market has already resolved")
    # Context the model uses for novelty judgment.
    active_watch_tag_ids: list[str] = Field(
        ..., description="Union of tag_ids across currently watchlisted markets, for novelty/gap detection"
    )


class ScoutOutput(BaseIOSchema):
    """Scout's screening verdict for a single market."""
    market_id: str = Field(..., description="Echoes the input market id")
    screen_relevance_score: float = Field(
        ..., description="Relevance/interest score from 0.0 (ignore) to 1.0 (strong candidate)"
    )
    screen_confidence: float = Field(
        ..., description="Confidence in the score from 0.0 (low) to 1.0 (high)"
    )
    screen_flagged_reasons: list[str] = Field(
        ..., description="Reasons for the score, e.g. novel_topic_no_history, high_similarity_to_active_watch"
    )
    rationale: str = Field(..., description="One short sentence summarizing the screening judgment")



# ===========================================================================
# Plumber — watchlist management (MiniMax, per screened market / per task)
# One contract pair per task type (dec-003).  Plumber never decides WHEN
# to run — the orchestrator calls the right method with the right evidence.
# ===========================================================================

class PlumberWatchInput(BaseIOSchema):
    """Input for a watch/no-watch decision on a screened market."""
    market_id: str = Field(..., description="Polymarket market id")
    question: str = Field(..., description="Market question text")
    tag_ids: list[str] = Field(..., description="Market's tag ids")
    liquidity: float = Field(..., description="Current liquidity")
    volume_24h: float = Field(..., description="24-hour trading volume")
    scout_relevance_score: float = Field(..., description="Scout's screening verdict, upstream evidence")
    scout_flagged_reasons: list[str] = Field(..., description="Scout's reasons (novelty, overlap, etc.)")
    current_watchlist_summary: str = Field(
        ..., description="Brief digest of what's already watched, for redundancy checks"
    )


class PlumberWatchDecision(BaseIOSchema):
    """Watch/no-watch verdict + initial per-market data-similarity threshold."""
    action: Literal["watch", "reject", "defer"] = Field(..., description="watch=activate, reject=permanent skip, defer=retry later")
    confidence: float = Field(..., ge=0.0, le=1.0, description="Confidence in the decision")
    initial_data_similarity_threshold: float = Field(
        ..., ge=0.0, le=1.0,
        description="If watched, the minimum Clerk score for an incoming item to count as a real signal. Ignored for reject/defer."
    )
    reasoning: str = Field(..., description="One short sentence justifying the decision")


class CandidateTag(BaseIOSchema):
    """A tag candidate for channel matching — gives the LLM both the id and a human-readable label."""
    id: str = Field(..., description="Tag id as it appears in the DB")
    label: str = Field(..., description="Human-readable tag label, e.g. 'Iran', 'Strait of Hormuz'")
    slug: str = Field(..., description="Tag slug, e.g. 'iran', 'strait-of-hormuz'")


class PlumberChannelInput(BaseIOSchema):
    """Input for matching a new scraped subscription/channel to existing tags."""
    channel_name: str = Field(..., description="Valkey channel/stream name discovered")
    sample_content: list[str] = Field(..., description="A few recent items from the channel for context")
    candidate_tags: list[CandidateTag] = Field(
        ...,
        description="Tag id+label+slug pairs to match against — the LLM needs labels to reason semantically",
    )


class PlumberChannelDecision(BaseIOSchema):
    """Channel provisioning verdict with matched tags."""
    action: Literal["provision", "skip"] = Field(..., description="provision=assign tags + activate, skip=ignore")
    matched_tag_ids: list[str] = Field(..., description="Tag ids matched to this channel (empty on skip)")
    reasoning: str = Field(..., description="One short sentence")


class PlumberThresholdInput(BaseIOSchema):
    """Input for reviewing whether a watched market's threshold needs tuning."""
    market_id: str = Field(..., description="Polymarket market id")
    current_threshold: float = Field(..., description="Current data_similarity_threshold")
    recent_score_summary: str = Field(..., description="Digest of recent Clerk scores for this market")
    trade_outcomes_summary: str = Field(..., description="Realized pnl/outcome digest for this market, if any")


class PlumberThresholdAdjustment(BaseIOSchema):
    """Threshold tuning verdict."""
    action: Literal["raise_threshold", "lower_threshold", "no_change", "unwatch"] = Field(
        ..., description="How to adjust the market's data_similarity_threshold"
    )
    proposed_value: float = Field(
        ..., ge=0.0, le=1.0,
        description="New threshold value. For no_change, echoes current. For unwatch, ignored."
    )
    reasoning: str = Field(..., description="One short sentence")
