"""Provider adapters: live (Apollo, Prospeo, Hunter, pattern+verify) and a deterministic mock world.

Adapters return ProviderResponse on a match or a clean miss (email=None), and raise
RateLimited / TransientError / PermanentError otherwise. Billing and verification happen
in the waterfall, not here, so every provider is costed the same way.
"""

from __future__ import annotations

import asyncio
import hashlib
import math
import random
from statistics import NormalDist
from typing import Protocol

import httpx

from .models import Lead, ProviderResponse, Verification
from .ratelimit import PermanentError, RateLimited, TransientError
from .settings import Catalogue, ProviderConfig, Settings
from .verify import Verifier


class Provider(Protocol):
    name: str

    def can_handle(self, lead: Lead) -> bool: ...

    async def lookup(self, lead: Lead, attempt: int) -> ProviderResponse: ...


def _has_person(lead: Lead) -> bool:
    return bool(lead.first_name and lead.last_name)


def _retry_after(r: httpx.Response) -> float | None:
    try:
        return float(r.headers["retry-after"])
    except (KeyError, ValueError):
        return None


async def _send(http: httpx.AsyncClient, method: str, url: str, **kw) -> httpx.Response:
    try:
        return await http.request(method, url, **kw)
    except (httpx.TimeoutException, httpx.TransportError) as e:
        raise TransientError(f"{type(e).__name__}: {e}") from e


def _common_errors(r: httpx.Response, name: str) -> None:
    if r.status_code == 429:
        raise RateLimited(_retry_after(r), 429)
    if r.status_code >= 500:
        raise TransientError(f"{name} {r.status_code}", r.status_code)
    if r.status_code in (401, 402):
        raise PermanentError(f"{name} {r.status_code}: {r.text[:200]}", r.status_code)


# --------------------------------------------------------------------------- live adapters


class ApolloProvider:
    """POST /api/v1/people/match (query params). Bills only when credit-consuming data is found."""

    name = "apollo"
    url = "https://api.apollo.io/api/v1/people/match"

    def __init__(self, http: httpx.AsyncClient, api_key: str):
        self.http, self.key = http, api_key

    def can_handle(self, lead: Lead) -> bool:
        return bool(lead.linkedin_url or lead.email or (_has_person(lead) and (lead.domain or lead.company_name)))

    async def lookup(self, lead: Lead, attempt: int) -> ProviderResponse:
        params = {k: v for k, v in {
            "first_name": lead.first_name, "last_name": lead.last_name, "domain": lead.domain,
            "organization_name": lead.company_name, "linkedin_url": lead.linkedin_url, "email": lead.email,
        }.items() if v}
        r = await _send(self.http, "POST", self.url, params=params, headers={"x-api-key": self.key})
        _common_errors(r, self.name)
        if r.status_code == 404:
            return ProviderResponse(None, 404, credits=0)
        if r.status_code >= 400:
            raise PermanentError(f"apollo {r.status_code}: {r.text[:200]}", r.status_code)
        person = (r.json() or {}).get("person") or {}
        email = person.get("email")
        if not email or "email_not_unlocked" in email:
            return ProviderResponse(None, r.status_code, credits=0)
        return ProviderResponse(
            email=email.lower(),
            http_status=r.status_code,
            status_hint="verified" if person.get("email_status") == "verified" else person.get("email_status"),
            data={"title": person.get("title"), "linkedin_url": person.get("linkedin_url")},
        )


class ProspeoProvider:
    """POST /enrich-person. NO_MATCH comes back as HTTP 400 and is not billed."""

    name = "prospeo"
    url = "https://api.prospeo.io/enrich-person"

    def __init__(self, http: httpx.AsyncClient, api_key: str):
        self.http, self.key = http, api_key

    def can_handle(self, lead: Lead) -> bool:
        return bool(lead.linkedin_url or lead.email or (_has_person(lead) and (lead.domain or lead.company_name)))

    async def lookup(self, lead: Lead, attempt: int) -> ProviderResponse:
        data = {k: v for k, v in {
            "first_name": lead.first_name, "last_name": lead.last_name, "company_website": lead.domain,
            "company_name": lead.company_name, "linkedin_url": lead.linkedin_url, "email": lead.email,
        }.items() if v}
        r = await _send(self.http, "POST", self.url, headers={"X-KEY": self.key},
                        json={"only_verified_email": True, "data": data})
        _common_errors(r, self.name)
        body = r.json() if r.content else {}
        if body.get("error"):
            code = body.get("error_code", "")
            if code == "NO_MATCH":
                return ProviderResponse(None, r.status_code, credits=0)
            if code == "INTERNAL_ERROR":
                raise TransientError(f"prospeo {code}", r.status_code)
            if "rate" in code.lower():
                raise RateLimited(_retry_after(r), r.status_code)
            raise PermanentError(f"prospeo {code}", r.status_code)
        person = body.get("person") or {}
        em = person.get("email") or {}
        if not em.get("email"):
            return ProviderResponse(None, r.status_code, credits=0)
        return ProviderResponse(
            email=em["email"].lower(),
            http_status=r.status_code,
            status_hint=(em.get("status") or "").lower() or None,
            data={"title": person.get("job_title") or person.get("title"), "linkedin_url": person.get("linkedin_url")},
        )


class HunterProvider:
    """GET /v2/email-finder. No email = no credit. Hunter uses 403 for rate limit and 429 for quota."""

    name = "hunter"
    url = "https://api.hunter.io/v2/email-finder"

    def __init__(self, http: httpx.AsyncClient, api_key: str):
        self.http, self.key = http, api_key

    def can_handle(self, lead: Lead) -> bool:
        return bool(_has_person(lead) and lead.domain)

    async def lookup(self, lead: Lead, attempt: int) -> ProviderResponse:
        r = await _send(self.http, "GET", self.url, headers={"X-API-KEY": self.key}, params={
            "domain": lead.domain, "first_name": lead.first_name, "last_name": lead.last_name})
        if r.status_code == 403:
            raise RateLimited(_retry_after(r) or 1.0, 403)
        if r.status_code == 429:
            raise PermanentError("hunter monthly quota used up", 429)
        _common_errors(r, self.name)
        if r.status_code == 404:
            return ProviderResponse(None, 404, credits=0)
        if r.status_code >= 400:
            raise PermanentError(f"hunter {r.status_code}: {r.text[:200]}", r.status_code)
        d = (r.json() or {}).get("data") or {}
        if not d.get("email"):
            return ProviderResponse(None, r.status_code, credits=0)
        status = ((d.get("verification") or {}).get("status") or "").lower()
        return ProviderResponse(
            email=d["email"].lower(),
            http_status=r.status_code,
            status_hint="verified" if status == "valid" else status or None,
            credits=float(r.headers.get("x-credits-used", 1) or 1),
            data={"title": d.get("position"), "linkedin_url": d.get("linkedin_url")},
        )


PATTERNS = ["{f}.{l}", "{f}", "{fi}{l}", "{f}{l}", "{f}{li}", "{fi}.{l}"]


def candidates(lead: Lead) -> list[str]:
    f, l = lead.first_name.lower(), lead.last_name.lower().replace(" ", "")
    if not (f and l and lead.domain):
        return []
    parts = {"f": f, "l": l, "fi": f[0], "li": l[0]}
    return [p.format(**parts) + "@" + lead.domain for p in PATTERNS]


class PatternProvider:
    """Guess common patterns and probe them with the verifier. Costs only verifier checks."""

    name = "pattern"

    def __init__(self, verifier: Verifier, max_probes: int = 3):
        self.verifier, self.max_probes = verifier, max_probes

    def can_handle(self, lead: Lead) -> bool:
        return bool(_has_person(lead) and lead.domain)

    async def lookup(self, lead: Lead, attempt: int) -> ProviderResponse:
        first_risky: tuple[str, Verification] | None = None
        for email in candidates(lead)[: self.max_probes]:
            v = await self.verifier.verify(email)
            if not v.mx:
                break
            if v.status == "valid":
                return ProviderResponse(email, verification=v)
            if v.status == "catch_all":  # every guess will "pass" on a catch-all domain: stop probing
                return ProviderResponse(email, verification=v)
            if v.status == "unknown" and not first_risky:
                first_risky = (email, v)
        if first_risky:
            return ProviderResponse(first_risky[0], verification=first_risky[1])
        return ProviderResponse(None, credits=0)


# --------------------------------------------------------------------------- mock world


class MockWorld:
    """Deterministic simulation of providers with overlapping coverage.

    Every lead has a hidden "findability" z; provider i finds it when
    Phi(sqrt(rho)*z + sqrt(1-rho)*eps_i) < hit_rate_i (a Gaussian copula). Each provider keeps
    its configured hit rate exactly, while coverage overlaps the way real vendors do.
    Each person has one true address. A hit returns it with probability valid_rate, else a
    wrong pattern. Catch-all domains make even the right address unverifiable ("risky").
    """

    def __init__(self, catalogue: Catalogue, settings: Settings, catch_all_rate: float = 0.08):
        self.cat = catalogue
        self.settings = settings
        self.catch_all_rate = catch_all_rate
        self.rho = catalogue.correlation
        self.nd = NormalDist()
        self._true: set[str] = set()   # true addresses handed out so far (the verifier's ground truth)

    @staticmethod
    def u(*parts: object) -> float:
        h = hashlib.sha256("|".join(map(str, parts)).encode()).digest()
        return (int.from_bytes(h[:8], "big") + 0.5) / 2**64

    def true_email(self, lead: Lead) -> str:
        cands = candidates(lead) or [f"{lead.key[:8]}@{lead.domain or 'example.test'}"]
        weights = [0.45, 0.15, 0.2, 0.1, 0.05, 0.05][: len(cands)]
        x, acc = self.u("pattern", lead.key), 0.0
        for c, w in zip(cands, weights):
            acc += w / sum(weights)
            if x < acc:
                return c
        return cands[0]

    def is_catch_all(self, domain: str) -> bool:
        return self.u("catchall", domain) < self.catch_all_rate

    def hit(self, provider: str, lead: Lead, hit_rate: float) -> bool:
        z = self.nd.inv_cdf(self.u("lead", lead.key))
        e = self.nd.inv_cdf(self.u("prov", provider, lead.key))
        return self.nd.cdf(math.sqrt(self.rho) * z + math.sqrt(1 - self.rho) * e) < hit_rate

    def truth(self, email: str) -> str:
        if self.is_catch_all(email.split("@", 1)[-1]):
            return "catch_all"
        if email in self._true:
            return "valid"
        # An address no provider produced (e.g. an email already on the input row): coin flip, 60% good.
        return "valid" if self.u("input", email) < 0.6 and "." in email.split("@")[0] else "invalid"

    def remember(self, lead: Lead) -> str:
        t = self.true_email(lead)
        self._true.add(t)
        return t

    async def latency(self, median_ms: float, *seed: object) -> None:
        scale = self.settings.mock_latency_scale
        if scale <= 0:
            return
        rng = random.Random(str(seed))
        await asyncio.sleep(rng.lognormvariate(math.log(median_ms * scale / 1000), 0.45))


class MockProvider:
    def __init__(self, cfg: ProviderConfig, world: MockWorld, verifier: Verifier | None = None):
        self.name = cfg.name
        self.cfg = cfg
        self.world = world
        self.verifier = verifier  # pattern-style providers verify their own guesses

    def can_handle(self, lead: Lead) -> bool:
        if self.name in ("hunter", "pattern"):
            return bool(_has_person(lead) and lead.domain)
        return True

    async def lookup(self, lead: Lead, attempt: int) -> ProviderResponse:
        w, s = self.world, self.world.settings
        await w.latency(self.cfg.mock_latency_ms, self.name, lead.key, attempt)
        if self.name in s.outages:
            raise TransientError(f"{self.name} 503 (simulated outage)", 503)
        if w.u("err", self.name, lead.key, attempt) < s.mock_error_rate:
            raise TransientError(f"{self.name} 502 (simulated)", 502)
        if not w.hit(self.name, lead, self.cfg.mock_hit_rate):
            return ProviderResponse(None, 404 if self.name == "apollo" else 200, credits=0)
        true = w.remember(lead)
        if w.u("correct", self.name, lead.key) < self.cfg.mock_valid_rate:
            email = true
        else:  # wrong pattern
            wrong = [c for c in candidates(lead) if c != true] or ["x" + true]
            email = wrong[int(w.u("wrong", self.name, lead.key) * len(wrong))]
        resp = ProviderResponse(email, status_hint="verified" if email == true and self.name != "pattern" else None,
                                data={"title": "VP Sales" if w.u("title", lead.key) < 0.3 else "Head of Growth"})
        if self.verifier is not None:
            resp.verification = await self.verifier.verify(email)
            if resp.verification.status == "invalid":  # a real prober would not return a rejected guess
                return ProviderResponse(None, credits=0)
        return resp


class MockVerifier:
    def __init__(self, world: MockWorld, usd_per_check: float, latency_ms: float):
        self.world, self.usd, self.latency_ms = world, usd_per_check, latency_ms

    async def verify(self, email: str) -> Verification:
        await self.world.latency(self.latency_ms, "verify", email)
        return Verification(self.world.truth(email), mx=True, usd_cost=self.usd, detail="mock")


def build_providers(settings: Settings, cat: Catalogue, http: httpx.AsyncClient) -> tuple[dict[str, Provider], Verifier]:
    """Mock mode: every catalogue provider is simulated. Live mode: only providers with keys."""
    if settings.provider_mode == "mock":
        world = MockWorld(cat, settings)
        verifier = MockVerifier(world, cat.verifier_usd, cat.verifier_mock_latency_ms)
        providers = {
            name: MockProvider(cfg, world, verifier if name == "pattern" else None)
            for name, cfg in cat.providers.items()
        }
        return providers, verifier

    from .verify import LiveVerifier

    verifier = LiveVerifier(http, mv_key=settings.millionverifier_api_key, smtp_probe=settings.smtp_probe,
                            smtp_from=settings.smtp_probe_from, usd_per_check=cat.verifier_usd)
    live: dict[str, Provider] = {}
    if settings.apollo_api_key:
        live["apollo"] = ApolloProvider(http, settings.apollo_api_key)
    if settings.prospeo_api_key:
        live["prospeo"] = ProspeoProvider(http, settings.prospeo_api_key)
    if settings.hunter_api_key:
        live["hunter"] = HunterProvider(http, settings.hunter_api_key)
    if settings.millionverifier_api_key or settings.smtp_probe:  # guesses are worthless unless we can check them
        live["pattern"] = PatternProvider(verifier)
    return {n: p for n, p in live.items() if n in cat.providers}, verifier
