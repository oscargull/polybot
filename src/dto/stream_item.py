from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class StreamItem:
    message_id: str
    data: dict[str, Any]
    channel: str | None = None
