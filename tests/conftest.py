from __future__ import annotations

import pytest

from riffle.engine import Engine
from riffle.models import Lead, ProviderResponse, Verification
from riffle.ratelimit import PermanentError, TransientError
from riffle.settings import Catalogue, ProviderConfig, Settings
from riffle.store import MemoryStore


def make_settings(**kw) -> Settings:
    base = dict(provider_mode="mock", database_url="", mock_latency_scale=0.0, mock_error_rate=0.0,
                retry_base_seconds=0.001, crm="none", _env_file=None)
    base.update(kw)
    return Settings(**base)


def pcfg(name: str, usd: float = 0.02, prior: float = 0.4, charge_on: str = "match") -> ProviderConfig:
    return ProviderConfig(name=name, usd_per_call=usd, charge_on=charge_on, prior_verified_rate=prior,  # type: ignore[arg-type]
                          capacity=100, refill_per_sec=1000)


class Scripted:
    """Provider that answers from a script: {"email": ..., "hint": ...} | "miss" | "error" | "permanent"."""

    def __init__(self, name: str, answer):
        self.name = name
        self.answer = answer
        self.calls = 0

    def can_handle(self, lead: Lead) -> bool:
        return True

    async def lookup(self, lead: Lead, attempt: int) -> ProviderResponse:
        self.calls += 1
        a = self.answer(lead) if callable(self.answer) else self.answer
        if a == "miss":
            return ProviderResponse(None, credits=0)
        if a == "error":
            raise TransientError("503", 503)
        if a == "permanent":
            raise PermanentError("401 bad key", 401)
        return ProviderResponse(a["email"], status_hint=a.get("hint"))


class TableVerifier:
    """valid unless the address is listed."""

    def __init__(self, table: dict[str, str] | None = None, usd: float = 0.003):
        self.table = table or {}
        self.usd = usd
        self.checked: list[str] = []

    async def verify(self, email: str) -> Verification:
        self.checked.append(email)
        return Verification(self.table.get(email, "valid"), mx=True, usd_cost=self.usd)  # type: ignore[arg-type]


def make_engine(providers: dict[str, Scripted], configs: dict[str, ProviderConfig] | None = None,
                verifier: TableVerifier | None = None, order="auto", crm=None, **settings_kw) -> Engine:
    configs = configs or {n: pcfg(n) for n in providers}
    cat = Catalogue(providers=configs, order=order, ledger_prior_weight=50, verifier_usd=0.003)
    return Engine(make_settings(**settings_kw), cat, providers, verifier or TableVerifier(), MemoryStore(), crm=crm)


@pytest.fixture
def lead() -> Lead:
    return Lead(key="k1", first_name="Ava", last_name="Patel", domain="northlabs.example", company_name="North Labs")
