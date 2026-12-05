from __future__ import annotations

import asyncio
import time

import httpx
import pytest
import respx

from riffle.models import Lead, Verification
from riffle.normalize import InvalidLead, normalize, normalize_domain
from riffle.providers import ApolloProvider, HunterProvider, ProspeoProvider, candidates
from riffle.ratelimit import PermanentError, RateLimited, TokenBucket, TransientError, call_with_retry
from riffle.verify import classify

# ------------------------------------------------------------------ normalize


@pytest.mark.parametrize("raw", ["https://www.Acme.io/about?x=1", "acme.io", "WWW.ACME.IO", "http://acme.io:8080/", "jane@acme.io"])
def test_domain_variants(raw):
    assert normalize_domain(raw) == "acme.io"


def test_same_person_same_key_across_formats():
    a = normalize({"first_name": " jane ", "last_name": "DOE", "website": "https://www.acme.io/"})
    b = normalize({"firstName": "Jane", "lastName": "Doe", "company_domain": "acme.io"})
    c = normalize({"name": "Jane Doe, MBA", "domain": "ACME.IO"})
    assert a.key == b.key == c.key
    assert (a.first_name, a.last_name) == ("Jane", "Doe")


def test_linkedin_wins_identity():
    a = normalize({"linkedin_url": "https://www.linkedin.com/in/Jane-Doe-123/?trk=x"})
    b = normalize({"linkedin": "linkedin.com/in/jane-doe-123", "first_name": "J", "last_name": "D", "domain": "x.io"})
    assert a.key == b.key and a.linkedin_url == "https://www.linkedin.com/in/jane-doe-123"


def test_unusable_row_rejected():
    with pytest.raises(InvalidLead):
        normalize({"first_name": "Jane", "company_name": "Acme"})


def test_candidates():
    lead = Lead(key="k", first_name="Ava", last_name="Van Patel", domain="x.io")
    assert candidates(lead)[:3] == ["ava.vanpatel@x.io", "ava@x.io", "avanpatel@x.io"]


# ------------------------------------------------------------------ verification rules


def test_classify():
    assert classify(Verification("valid"), None, "a@x.io") == ("verified", 0.95)
    assert classify(Verification("unknown"), "verified", "a@x.io")[0] == "verified"   # trust provider when MX-only
    assert classify(Verification("unknown"), None, "a@x.io")[0] == "risky"
    assert classify(Verification("catch_all"), "verified", "a@x.io")[0] == "risky"
    assert classify(Verification("invalid"), "verified", "a@x.io")[0] == "invalid"
    assert classify(Verification("valid"), None, "info@x.io")[1] == 0.8                 # role account penalty


# ------------------------------------------------------------------ rate limiting / retry


async def test_token_bucket_paces_after_burst():
    b = TokenBucket(capacity=2, refill_per_sec=20)
    t0 = time.monotonic()
    for _ in range(6):
        await b.acquire()
    assert time.monotonic() - t0 >= 0.18   # 2 free, then 4 at 20/s


async def test_penalize_blocks_everyone():
    b = TokenBucket(capacity=10, refill_per_sec=100)
    b.penalize(0.2)
    t0 = time.monotonic()
    await b.acquire()
    assert time.monotonic() - t0 >= 0.19


async def test_retry_transient_then_success():
    seen = []

    async def fn(attempt):
        seen.append(attempt)
        if attempt < 3:
            raise TransientError("502")
        return "ok"

    assert await call_with_retry(fn, None, attempts=3, base=0.001) == ("ok", 3)


async def test_retry_honours_retry_after_via_bucket():
    b = TokenBucket(capacity=10, refill_per_sec=1000)
    calls = []

    async def fn(attempt):
        calls.append(time.monotonic())
        if attempt == 1:
            raise RateLimited(retry_after=0.15)
        return "ok"

    await call_with_retry(fn, b, attempts=2)
    assert calls[1] - calls[0] >= 0.14


async def test_permanent_not_retried():
    n = 0

    async def fn(attempt):
        nonlocal n
        n += 1
        raise PermanentError("bad key")

    with pytest.raises(PermanentError):
        await call_with_retry(fn, None, attempts=3, base=0.001)
    assert n == 1


# ------------------------------------------------------------------ live adapters (HTTP mocked)

LEAD = Lead(key="k", first_name="Ava", last_name="Patel", domain="northlabs.io", company_name="North Labs")


@respx.mock
async def test_apollo_parses_and_hides_locked_emails():
    route = respx.post("https://api.apollo.io/api/v1/people/match").mock(side_effect=[
        httpx.Response(200, json={"person": {"email": "Ava@NorthLabs.io", "email_status": "verified", "title": "CRO"}}),
        httpx.Response(200, json={"person": {"email": "email_not_unlocked@domain.com"}}),
        httpx.Response(429, headers={"retry-after": "3"}),
    ])
    async with httpx.AsyncClient() as http:
        p = ApolloProvider(http, "k")
        r = await p.lookup(LEAD, 1)
        assert (r.email, r.status_hint, r.data["title"]) == ("ava@northlabs.io", "verified", "CRO")
        assert route.calls[0].request.headers["x-api-key"] == "k"
        assert "domain=northlabs.io" in str(route.calls[0].request.url)
        assert (await p.lookup(LEAD, 1)).email is None
        with pytest.raises(RateLimited) as e:
            await p.lookup(LEAD, 1)
        assert e.value.retry_after == 3


@respx.mock
async def test_prospeo_no_match_is_a_free_miss():
    respx.post("https://api.prospeo.io/enrich-person").mock(side_effect=[
        httpx.Response(200, json={"error": False, "person": {"email": {"email": "ava@northlabs.io", "status": "VERIFIED"}}}),
        httpx.Response(400, json={"error": True, "error_code": "NO_MATCH"}),
        httpx.Response(400, json={"error": True, "error_code": "INSUFFICIENT_CREDITS"}),
    ])
    async with httpx.AsyncClient() as http:
        p = ProspeoProvider(http, "k")
        r = await p.lookup(LEAD, 1)
        assert (r.email, r.status_hint) == ("ava@northlabs.io", "verified")
        miss = await p.lookup(LEAD, 1)
        assert miss.email is None and miss.credits == 0
        with pytest.raises(PermanentError):
            await p.lookup(LEAD, 1)


@respx.mock
async def test_hunter_403_is_rate_limit_429_is_quota():
    respx.get("https://api.hunter.io/v2/email-finder").mock(side_effect=[
        httpx.Response(200, json={"data": {"email": "ava@northlabs.io", "score": 94, "verification": {"status": "valid"}}}),
        httpx.Response(403, json={}),
        httpx.Response(429, json={}),
    ])
    async with httpx.AsyncClient() as http:
        p = HunterProvider(http, "k")
        assert (await p.lookup(LEAD, 1)).status_hint == "verified"
        with pytest.raises(RateLimited):
            await p.lookup(LEAD, 1)
        with pytest.raises(PermanentError):
            await p.lookup(LEAD, 1)


@respx.mock
async def test_network_errors_are_transient():
    respx.get("https://api.hunter.io/v2/email-finder").mock(side_effect=httpx.ConnectTimeout("slow"))
    async with httpx.AsyncClient() as http:
        with pytest.raises(TransientError):
            await HunterProvider(http, "k").lookup(LEAD, 1)
