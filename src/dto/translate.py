from __future__ import annotations

import json
import logging
from typing import Any

from src.dto.data_item import DataItem
from src.dto.stream_item import StreamItem

logger = logging.getLogger(__name__)


def decode_payload(item: StreamItem) -> dict[str, Any]:
    """
    Unwrap the scraper's nested JSON envelope and return the decoded payload
    dict with all fields (content, embedding, url, raw_metadata, etc.).
    
    Scrapyou publishes each stream entry as:
        {"data": "<json_string>"}
    where <json_string> contains the actual payload fields.
    """
    raw_field = item.data.get("data")
    if raw_field is None:
        return item.data
    if isinstance(raw_field, str):
        try:
            return json.loads(raw_field)
        except json.JSONDecodeError:
            logger.warning("Failed to decode JSON payload for msg=%s", item.message_id)
            return {}
    if isinstance(raw_field, bytes):
        return json.loads(raw_field.decode())
    if isinstance(raw_field, dict):
        return raw_field
    return {}


def stream_item_to_data_item(item: StreamItem) -> DataItem:
    """Convert a StreamItem into a typed DataItem for agent consumption."""
    raw = decode_payload(item)

    def _get(key: str, default: Any = None) -> Any:
        val = raw.get(key, default)
        if val is None:
            return default
        if isinstance(val, bytes):
            return val.decode()
        return val

    return DataItem(
        id=str(_get("id", item.message_id)),
        content=str(_get("content", "")),
        author=_get("author"),
        source=str(_get("source", "unknown")),
        author_followers=int(_get("author_followers", 0)) or None,
        author_account_age_days=int(_get("author_account_age_days", 0)) or None,
        engagement_score=float(_get("engagement_score", 0.0)) or None,
    )
