"""Settings loaded from TOML at startup.

Sections currently promoted to dataclasses:
  - [valkey]              connection + stream/group for the ingestor
  - [markets]             discovery-pipeline gates (shared by monitor/ + Scout)
  - [agents.clerk]        relevance-gating thresholds
  - [agents.plumber]      watchlist/channel management caps
  - [models.qwen]         self-hosted LLM (api_base built from LLAMA_HOST/PORT)
  - [models.minimax]      cloud LLM
  - [models.deepseek]     cloud LLM

Everything else stays in `settings.raw` until it earns a dataclass.
"""

from __future__ import annotations

import os
import tomllib
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()

CONFIG_DIR = Path(__file__).resolve().parent


@dataclass
class ValkeySettings:
    host: str
    port: int
    stream_prefix: str
    group_name: str
    block_ms: int
    count: int

    @property
    def url(self) -> str:
        return f"redis://{self.host}:{self.port}"

    def stream_key(self, channel: str) -> str:
        return f"{self.stream_prefix}:{channel}"


@dataclass
class MarketSettings:
    min_liquidity: float
    min_volume_24h: float
    min_market_age_days: int
    high_volume_age_bypass: float
    min_screen_relevance: float
    max_market_age_days: int
    watchlist_max_active_markets: int
    tag_allowlist: list[int]
    tag_blocklist: list[int]
    clerk_max_candidates: int = 10

@dataclass
class ClerkSettings:
    discard_below: float
    tag_prefilter_enabled: bool


@dataclass
class PlumberSettings:
    max_new_channels_per_day: int
    max_channel_modifications_per_day: int


@dataclass
class ModelSettings:
    api_base: str
    model: str
    max_tokens: int = 4096
    enable_thinking: bool = False


@dataclass
class DiscoverySettings:
    scan_interval_seconds: int
    inactivity_threshold_hours: int
    sample_content_count: int


@dataclass
class Settings:
    valkey: ValkeySettings
    markets: MarketSettings
    clerk: ClerkSettings
    plumber: PlumberSettings
    discovery: DiscoverySettings
    qwen: ModelSettings
    minimax: ModelSettings
    deepseek: ModelSettings
    raw: dict = None


def load_toml(path: Path) -> dict:
    with open(path, "rb") as f:
        return tomllib.load(f)


def load_settings(config_path: Path = CONFIG_DIR / "config.toml") -> Settings:
    cfg = load_toml(config_path)

    vk = cfg["valkey"]
    valkey = ValkeySettings(
        host=os.environ["VALKEY_HOST"],
        port=int(os.environ["VALKEY_PORT"]),
        stream_prefix=vk["stream_prefix"],
        group_name=vk["group_name"],
        block_ms=vk["block_ms"],
        count=vk["count"],
    )

    markets = MarketSettings(**cfg["markets"])

    discovery = DiscoverySettings(**cfg["discovery"])

    agents = cfg.get("agents", {})
    clerk = ClerkSettings(**agents["clerk"])
    plumber = PlumberSettings(**agents["plumber"])

    models = cfg.get("models", {})
    qwen = ModelSettings(
        api_base=f"http://{os.environ['LLAMA_HOST']}:{os.environ['LLAMA_PORT']}/v1",
        model=models["qwen"]["model"],
        max_tokens=models["qwen"].get("max_tokens", 4096),
        enable_thinking=models["qwen"].get("enable_thinking", False),
    )
    minimax = ModelSettings(**models["minimax"])
    deepseek = ModelSettings(**models["deepseek"])

    return Settings(
        valkey=valkey,
        markets=markets,
        clerk=clerk,
        plumber=plumber,
        discovery=discovery,
        qwen=qwen,
        minimax=minimax,
        deepseek=deepseek,
        raw=cfg,
    )


settings = load_settings()
