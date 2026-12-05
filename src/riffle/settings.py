"""Runtime settings (env / .env) and the provider catalogue (config/providers.yaml)."""

from __future__ import annotations

from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Literal

import yaml
from pydantic import AliasChoices, Field
from pydantic_settings import BaseSettings, SettingsConfigDict

ROOT = Path(__file__).resolve().parents[2]


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=ROOT / ".env", extra="ignore")

    # Comma-separated keys accepted in the X-API-Key header (Clay sends one of these).
    # WATERFALL_API_KEYS is the pre-rename name, still read so existing .env files keep working.
    riffle_api_keys: str = Field("dev-key-change-me", validation_alias=AliasChoices("RIFFLE_API_KEYS", "WATERFALL_API_KEYS"))
    # Empty = in-memory store (tests, quick look). Set a Postgres/Supabase URL for real use.
    database_url: str = ""
    dbos_system_url: str = ""                # default: DATABASE_URL, or a local SQLite file when that is empty
    providers_file: Path = ROOT / "config" / "providers.yaml"

    provider_mode: Literal["mock", "live"] = "mock"
    mock_latency_scale: float = 1.0          # 0 = instant mock providers (tests)
    mock_error_rate: float = 0.02            # transient 5xx per attempt
    mock_outage: str = ""                    # comma list of providers that fail every call (DLQ demo)

    apollo_api_key: str = ""
    prospeo_api_key: str = ""
    hunter_api_key: str = ""
    millionverifier_api_key: str = ""
    smtp_probe: bool = False                 # outbound port 25 is blocked on most home/cloud networks
    smtp_probe_from: str = "verify@example.com"

    crm: Literal["none", "mock", "hubspot", "salesforce"] = "none"
    crm_min_status: Literal["verified", "risky"] = "verified"
    hubspot_token: str = ""
    sf_instance_url: str = ""
    sf_access_token: str = ""
    sf_object: str = "Lead"
    sf_external_id_field: str = "Riffle_Key__c"
    sf_api_version: str = "v62.0"

    cache_ttl_days: int = 30
    negative_cache_days: int = 7
    retry_attempts: int = 3
    retry_base_seconds: float = 0.5
    http_timeout_seconds: float = 20.0
    sync_wait_seconds: float = 25.0          # Clay's HTTP column waits on us; return 202 after this
    queue_worker_concurrency: int = 25
    queue_rate_limit_per_sec: int = 20       # global lead starts / sec across all workers
    order_refresh_seconds: float = 60.0

    @property
    def api_keys(self) -> set[str]:
        return {k.strip() for k in self.riffle_api_keys.split(",") if k.strip()}

    @property
    def outages(self) -> set[str]:
        return {p.strip() for p in self.mock_outage.split(",") if p.strip()}


@dataclass(frozen=True)
class ProviderConfig:
    name: str
    usd_per_call: float
    charge_on: Literal["match", "call"]
    prior_verified_rate: float
    capacity: float
    refill_per_sec: float
    mock_hit_rate: float = 0.5
    mock_valid_rate: float = 0.9
    mock_latency_ms: float = 300.0


@dataclass(frozen=True)
class Catalogue:
    providers: dict[str, ProviderConfig]
    order: str | list[str] = "auto"
    ledger_prior_weight: float = 50.0
    correlation: float = 0.35
    call_overhead_usd: float = 0.001
    verifier_usd: float = 0.003
    verifier_mock_latency_ms: float = 120.0


def load_catalogue(path: Path) -> Catalogue:
    raw = yaml.safe_load(path.read_text())
    providers = {}
    for name, p in raw["providers"].items():
        mock = p.get("mock", {})
        providers[name] = ProviderConfig(
            name=name,
            usd_per_call=float(p["usd_per_call"]),
            charge_on=p.get("charge_on", "match"),
            prior_verified_rate=float(p.get("prior_verified_rate", 0.4)),
            capacity=float(p["rate"]["capacity"]),
            refill_per_sec=float(p["rate"]["refill_per_sec"]),
            mock_hit_rate=float(mock.get("hit_rate", 0.5)),
            mock_valid_rate=float(mock.get("valid_rate", 0.9)),
            mock_latency_ms=float(mock.get("latency_ms", 300)),
        )
    ver = raw.get("verifier", {})
    return Catalogue(
        providers=providers,
        order=raw.get("order", "auto"),
        ledger_prior_weight=float(raw.get("ledger_prior_weight", 50)),
        correlation=float(raw.get("correlation", 0.35)),
        call_overhead_usd=float(raw.get("call_overhead_usd", 0.001)),
        verifier_usd=float(ver.get("usd_per_check", 0.003)),
        verifier_mock_latency_ms=float(ver.get("mock", {}).get("latency_ms", 120)),
    )


@lru_cache
def get_settings() -> Settings:
    return Settings()
