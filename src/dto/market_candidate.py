"""
Typed domain object for a market being screened.

Derived from the ``markets`` table row (see ``src/storage/models.py``) but
kept as a stable readable shape so Scout's input surface stays explicit
even if the table schema changes (dec-006 principle).
"""
from __future__ import annotations

from pydantic import BaseModel


class MarketCandidate(BaseModel):
    id: str
    question: str | None = None
    tag_ids: list[str] = []
    liquidity: float | None = None
    volume_24h: float | None = None
    age_days: float | None = None
    resolved: bool = False
