"""The waterfall: cache -> providers in cost-per-verified order -> verify -> short-circuit -> CRM.

Every side effect runs through `step(name, fn, *args)`. Inside a DBOS workflow that is
DBOS.run_step_async, so each provider call is checkpointed in Postgres: if the process
dies mid-lead, recovery resumes after the last finished call and never pays for it twice.
Outside DBOS (tests, benchmark) `inline_step` just awaits the function.
"""

from __future__ import annotations

import hashlib
import json
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

from .crm import CRM
from .models import CallOutcome, EnrichResult, Lead
from .providers import Provider
from .ratelimit import PermanentError, RateLimited, TokenBucket, TransientError, call_with_retry
from .settings import Catalogue, Settings
from .store import Store
from .verify import Verifier, classify

StepFn = Callable[..., Awaitable[Any]]


async def inline_step(name: str, fn: Callable[..., Awaitable[Any]], *args: Any) -> Any:
    return await fn(*args)


@dataclass
class RunContext:
    workflow_id: str
    batch_id: str | None = None
    skip: tuple[str, ...] = ()      # providers to leave out (DLQ replay skips the ones that already answered)
    sync_crm: bool = False
    force: bool = False             # ignore the cache
    only: tuple[str, ...] = ()      # restrict to these providers (benchmarks: single-provider baseline)
    record_id: str | None = None    # leads row to write; a DLQ replay overwrites the failed run's row

    @property
    def record_key(self) -> str:
        return self.record_id or self.workflow_id


@dataclass
class Engine:
    settings: Settings
    catalogue: Catalogue
    providers: dict[str, Provider]
    verifier: Verifier
    store: Store
    crm: CRM | None = None
    buckets: dict[str, TokenBucket] = field(default_factory=dict)
    use_buckets: bool = True
    _order: tuple[float, list[str]] = (0.0, [])

    def __post_init__(self) -> None:
        for name in self.providers:
            cfg = self.catalogue.providers[name]
            self.buckets.setdefault(name, TokenBucket(cfg.capacity, cfg.refill_per_sec))

    # ------------------------------------------------------------------ ordering

    def score(self, name: str, stats: dict[str, dict]) -> float:
        """Expected USD per verified email: blended config prior + 30-day ledger. Lower goes first.

        cost / p is the classic optimal order for a sequential search. With pay-on-match pricing a miss
        is free, so a small per-call overhead stands in for the time a call takes.
        """
        cfg = self.catalogue.providers[name]
        w = self.catalogue.ledger_prior_weight
        p0 = cfg.prior_verified_rate
        match0 = min(1.0, p0 / 0.85)  # roughly 85% of found emails verify
        cost0 = cfg.usd_per_call * (match0 if cfg.charge_on == "match" else 1.0) + self.catalogue.verifier_usd * match0
        s = stats.get(name, {})
        calls, verified, spend = s.get("calls", 0), s.get("verified", 0), s.get("spend", 0.0)
        cost = (spend + w * cost0) / (calls + w) + self.catalogue.call_overhead_usd
        p = (verified + w * p0) / (calls + w)
        return cost / max(p, 1e-6)

    async def order(self) -> list[str]:
        if isinstance(self.catalogue.order, list):
            return [n for n in self.catalogue.order if n in self.providers]
        at, cached = self._order
        if cached and time.monotonic() - at < self.settings.order_refresh_seconds:
            return cached
        stats = await self.store.provider_stats()
        ranked = sorted(self.providers, key=lambda n: self.score(n, stats))
        self._order = (time.monotonic(), ranked)
        return ranked

    # ------------------------------------------------------------------ one provider call (a durable step)

    async def call_provider(self, name: str, lead: Lead, position: int, ctx: RunContext) -> CallOutcome:
        cfg = self.catalogue.providers[name]
        provider = self.providers[name]
        t0 = time.monotonic()
        try:
            resp, attempts = await call_with_retry(
                lambda attempt: provider.lookup(lead, attempt),
                self.buckets[name] if self.use_buckets else None,
                attempts=self.settings.retry_attempts,
                base=self.settings.retry_base_seconds,
            )
        except (RateLimited, TransientError, PermanentError) as e:
            out = CallOutcome(name, "error", latency_ms=int((time.monotonic() - t0) * 1000),
                              attempts=1 if isinstance(e, PermanentError) else self.settings.retry_attempts,
                              http_status=getattr(e, "http_status", None), error=f"{type(e).__name__}: {e}")
        else:
            billed = cfg.charge_on == "call" or bool(resp.email)
            usd = cfg.usd_per_call * (resp.credits or 1.0) if billed else 0.0
            if not resp.email:
                out = CallOutcome(name, "miss", usd_cost=usd, attempts=attempts, http_status=resp.http_status)
            else:
                v = resp.verification or await self.verifier.verify(resp.email)
                outcome, conf = classify(v, resp.status_hint, resp.email)
                out = CallOutcome(name, outcome, email=resp.email, confidence=conf, usd_cost=usd,  # type: ignore[arg-type]
                                  verify_usd_cost=0.0 if resp.verification else v.usd_cost, attempts=attempts,
                                  http_status=resp.http_status, data={k: v for k, v in resp.data.items() if v})
            out.latency_ms = int((time.monotonic() - t0) * 1000)
        await self.store.log_calls([self._ledger_row(out, lead, position, ctx)])
        return out

    async def verify_input(self, lead: Lead, ctx: RunContext) -> CallOutcome:
        """The row already has an email: check it before buying anything."""
        t0 = time.monotonic()
        v = await self.verifier.verify(lead.email)
        outcome, conf = classify(v, None, lead.email)
        out = CallOutcome("input", outcome, email=lead.email,  # type: ignore[arg-type]
                          confidence=conf, verify_usd_cost=v.usd_cost, latency_ms=int((time.monotonic() - t0) * 1000))
        await self.store.log_calls([self._ledger_row(out, lead, 0, ctx)])
        return out

    @staticmethod
    def _ledger_row(out: CallOutcome, lead: Lead, position: int, ctx: RunContext) -> dict:
        return {
            "workflow_id": ctx.workflow_id, "batch_id": ctx.batch_id, "lead_key": lead.key, "provider": out.provider,
            "position": position, "outcome": out.outcome, "matched": out.email is not None,
            "verified": out.outcome == "verified", "http_status": out.http_status, "attempts": out.attempts,
            "usd_cost": out.usd_cost, "verify_usd_cost": out.verify_usd_cost, "latency_ms": out.latency_ms,
            "error": out.error,
        }

    # ------------------------------------------------------------------ the waterfall

    async def waterfall(self, lead: Lead, ctx: RunContext, step: StepFn = inline_step) -> EnrichResult:
        calls: list[CallOutcome] = []
        best: CallOutcome | None = None

        if lead.email:
            out = await step("verify_input", self.verify_input, lead, ctx)
            calls.append(out)
            if out.outcome in ("verified", "risky"):
                best = out

        if not best or best.outcome != "verified":
            position = 0
            for name in await step("order", self.order):
                if name in ctx.skip or (ctx.only and name not in ctx.only) or not self.providers[name].can_handle(lead):
                    continue
                position += 1
                out = await step(f"provider:{name}", self.call_provider, name, lead, position, ctx)
                calls.append(out)
                if out.outcome == "verified":
                    best = out
                    break  # short-circuit: never pay the next provider for a lead we already have
                if out.outcome == "risky" and (best is None or out.confidence > best.confidence):
                    best = out

        errored = any(c.outcome == "error" for c in calls)
        if best and best.outcome == "verified":
            status = "verified"
        elif best:
            status = "risky"
        else:
            status = "failed" if errored else "not_found"
        return EnrichResult(
            key=lead.key, status=status, email=best.email if best else None,  # type: ignore[arg-type]
            confidence=best.confidence if best else 0.0, provider=best.provider if best else None,
            cost_usd=round(sum(c.total_usd for c in calls), 5), calls=calls,
            data=next((c.data for c in calls if c is best), {}),
        )

    # ------------------------------------------------------------------ full lead pipeline

    async def process(self, lead: Lead, ctx: RunContext, step: StepFn = inline_step) -> EnrichResult:
        t0 = time.monotonic()
        res: EnrichResult | None = None

        if not ctx.force:
            hit = await step("cache_get", self.store.cache_get, lead.key)
            if hit:
                res = EnrichResult.from_dict(hit["result"])
                res.cache_hit, res.avoided_cost_usd, res.cost_usd, res.calls = True, hit["cost_usd"], 0.0, []

        if res is None:
            res = await self.waterfall(lead, ctx, step)
            errored = res.errored
            if not errored:
                ttl = self.settings.negative_cache_days if res.status == "not_found" else self.settings.cache_ttl_days
                await step("cache_put", self.store.cache_put, lead.key, res, ttl)
            if errored and res.status != "verified":
                # Replay skips providers that cleanly had nothing; re-calling them would be wasted money.
                missed = [c.provider for c in res.calls if c.outcome in ("miss", "invalid") and c.provider != "input"]
                await step("dlq_add", self.store.dlq_add, "enrich", lead, ctx.batch_id, sorted(set(missed) | set(ctx.skip)),
                           "; ".join(c.error or "" for c in res.calls if c.error), ctx.record_key)

        if ctx.sync_crm and self.crm and res.email and (
            res.status == "verified" or (res.status == "risky" and self.settings.crm_min_status == "risky")
        ):
            res.crm = await self.sync_crm(lead, res, ctx, step)

        res.latency_ms = int((time.monotonic() - t0) * 1000)
        await step("record_lead", self.store.record_lead, ctx.record_key, ctx.batch_id, lead, res)
        return res

    async def sync_crm(self, lead: Lead, res: EnrichResult, ctx: RunContext, step: StepFn = inline_step) -> dict:
        assert self.crm is not None
        crm = self.crm
        payload = crm.payload(lead, res)
        digest = hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()[:32]
        seen = await step("crm_seen", self.store.crm_seen, crm.name, lead.key, digest)
        if seen:
            return {"crm": crm.name, "id": seen["crm_id"], "action": "unchanged"}

        async def upsert() -> dict:
            out, _ = await call_with_retry(lambda _a: crm.upsert(lead, payload), None,
                                           attempts=self.settings.retry_attempts, base=self.settings.retry_base_seconds)
            return out

        try:
            out = await step("crm_upsert", upsert)
        except (RateLimited, TransientError, PermanentError) as e:
            await step("dlq_add_crm", self.store.dlq_add, "crm", lead, ctx.batch_id, [], f"{type(e).__name__}: {e}",
                       ctx.record_key)
            return {"crm": crm.name, "action": "failed", "error": str(e)}
        await step("crm_mark", self.store.crm_mark, crm.name, lead.key, digest, out.get("id"), out["action"])
        return {"crm": crm.name, **out}
