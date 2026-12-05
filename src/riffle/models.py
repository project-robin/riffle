"""Data shapes shared by the API, the waterfall and the store."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Literal

from pydantic import AliasChoices, BaseModel, ConfigDict, Field

# verified  = deliverable email, safe to sequence
# risky     = email found but catch-all / unknown; we keep looking, and return it only if nothing better turns up
# not_found = every provider cleanly missed (cached as a negative result)
# failed    = at least one provider errored and nothing verified: goes to the dead-letter queue
LeadStatus = Literal["verified", "risky", "not_found", "failed"]
VerifyStatus = Literal["valid", "catch_all", "unknown", "invalid", "disposable"]


def _alias(*names: str) -> AliasChoices:
    return AliasChoices(*names)


class LeadIn(BaseModel):
    """What callers send. Accepts the column names Clay, HubSpot and CSV exports usually use."""

    model_config = ConfigDict(extra="ignore", str_strip_whitespace=True)

    first_name: str | None = Field(None, validation_alias=_alias("first_name", "firstName", "first", "firstname"))
    last_name: str | None = Field(None, validation_alias=_alias("last_name", "lastName", "last", "lastname"))
    full_name: str | None = Field(None, validation_alias=_alias("full_name", "fullName", "name"))
    company_domain: str | None = Field(
        None,
        validation_alias=_alias("company_domain", "domain", "website", "company_website", "companyDomain", "company_url"),
    )
    company_name: str | None = Field(None, validation_alias=_alias("company_name", "company", "companyName", "organization"))
    linkedin_url: str | None = Field(None, validation_alias=_alias("linkedin_url", "linkedin", "linkedinUrl", "person_linkedin_url"))
    email: str | None = Field(None, validation_alias=_alias("email", "work_email", "existing_email"))
    external_id: str | None = Field(None, validation_alias=_alias("external_id", "crm_id", "record_id", "id"))


@dataclass(frozen=True)
class Lead:
    """A normalized lead. `key` is the dedupe/cache key for this person."""

    key: str
    first_name: str = ""
    last_name: str = ""
    domain: str = ""
    company_name: str = ""
    linkedin_url: str = ""
    email: str = ""
    external_id: str = ""

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, d: dict) -> "Lead":
        return cls(**d)


@dataclass
class ProviderResponse:
    """What a provider adapter returns. Adapters raise RateLimited / TransientError instead of returning errors."""

    email: str | None
    http_status: int = 200
    status_hint: str | None = None          # the provider's own claim, e.g. "verified"
    verification: "Verification | None" = None   # set when the provider already ran our verifier (pattern)
    credits: float = 1.0
    data: dict = field(default_factory=dict)  # title, linkedin_url, ...


@dataclass
class Verification:
    status: VerifyStatus
    mx: bool = True
    usd_cost: float = 0.0
    detail: str = ""


@dataclass
class CallOutcome:
    """One provider call inside one waterfall run. Mirrors a provider_calls ledger row."""

    provider: str
    outcome: Literal["verified", "risky", "invalid", "miss", "error"]
    email: str | None = None
    confidence: float = 0.0
    usd_cost: float = 0.0
    verify_usd_cost: float = 0.0
    latency_ms: int = 0
    attempts: int = 1
    http_status: int | None = None
    error: str | None = None
    data: dict = field(default_factory=dict)

    @property
    def total_usd(self) -> float:
        return self.usd_cost + self.verify_usd_cost


@dataclass
class EnrichResult:
    key: str
    status: LeadStatus
    email: str | None = None
    confidence: float = 0.0
    provider: str | None = None
    cost_usd: float = 0.0
    avoided_cost_usd: float = 0.0     # what a cache hit saved
    cache_hit: bool = False
    latency_ms: int = 0
    calls: list[CallOutcome] = field(default_factory=list)
    data: dict = field(default_factory=dict)
    crm: dict | None = None

    @property
    def errored(self) -> list[str]:
        return [c.provider for c in self.calls if c.outcome == "error"]

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, d: dict) -> "EnrichResult":
        d = dict(d)
        d["calls"] = [CallOutcome(**c) for c in d.get("calls", [])]
        return cls(**d)

    def to_api(self) -> dict:
        """Flat response: easy to map to columns in Clay."""
        return {
            "email": self.email,
            "email_status": self.status,
            "verified": self.status == "verified",
            "confidence": round(self.confidence, 2),
            "provider": self.provider,
            "cost_usd": round(self.cost_usd, 4),
            "cache_hit": self.cache_hit,
            "avoided_cost_usd": round(self.avoided_cost_usd, 4),
            "providers_tried": [c.provider for c in self.calls],
            "title": self.data.get("title"),
            "linkedin_url": self.data.get("linkedin_url"),
            "latency_ms": self.latency_ms,
            "lead_key": self.key,
            "crm": self.crm,
        }
