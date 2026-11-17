"""
Typed domain object for an ingested data item.

A thin readable shape derived from the ``data_items`` table row (see
``src/storage/models.py``).  Agents consume this instead of a raw DB row so
their input surface stays explicit and stable even if the table schema
changes (dec-006 principle).
"""
from __future__ import annotations

from pydantic import BaseModel


class DataItem(BaseModel):
    id: str
    content: str
    author: str | None = None
    source: str
    author_followers: int | None = None
    author_account_age_days: int | None = None
    engagement_score: float | None = None
