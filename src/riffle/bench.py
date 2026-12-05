"""Benchmark: the same lead list through four strategies, against the simulated providers.

  apollo_only        one vendor, every row (duplicates included), no cache
  all_providers      every vendor on every row, in parallel: what a table with every enrichment column on costs
  waterfall_fixed    sequential + short-circuit + dedupe + cache, brand-name order (apollo, hunter, prospeo, pattern)
  waterfall_auto     same, ordered by expected cost per verified email (the engine's default)
  rerun_cached       the same list again a week later through waterfall_auto: cache hits only

Numbers come from the mock world in config/providers.yaml (hit rates, prices, latency). They show
how the mechanics change cost and coverage; your real numbers depend on your ICP and contracts.
"""

from __future__ import annotations

import asyncio
import json
import statistics
import time
from dataclasses import replace
from pathlib import Path

from .engine import Engine, RunContext
from .models import CallOutcome, EnrichResult, Lead
from .normalize import InvalidLead, normalize
from .runtime import build_engine
from .settings import Settings
from .store import MemoryStore

FIXED_ORDER = ["apollo", "hunter", "prospeo", "pattern"]


def _pct(xs: list[int], q: float) -> int:
    if len(xs) < 2:
        return xs[0] if xs else 0
    return int(statistics.quantiles(xs, n=100, method="inclusive")[int(q * 100) - 1])


async def _naive_all(engine: Engine, lead: Lead, ctx: RunContext) -> EnrichResult:
    t0 = time.monotonic()
    names = [n for n in engine.providers if engine.providers[n].can_handle(lead)]
    outs: list[CallOutcome] = await asyncio.gather(*(engine.call_provider(n, lead, i + 1, ctx) for i, n in enumerate(names)))
    ranked = sorted((o for o in outs if o.outcome in ("verified", "risky")),
                    key=lambda o: (o.outcome == "verified", o.confidence), reverse=True)
    best = ranked[0] if ranked else None
    return EnrichResult(key=lead.key, status=("verified" if best.outcome == "verified" else "risky") if best else "not_found",
                        email=best.email if best else None, provider=best.provider if best else None,
                        cost_usd=sum(o.total_usd for o in outs), calls=outs,
                        latency_ms=int((time.monotonic() - t0) * 1000))


async def run_strategy(name: str, rows: list[dict], settings: Settings, *, store: MemoryStore | None = None,
                       concurrency: int = 50, rate_limits: bool = False) -> tuple[dict, MemoryStore]:
    store = store or MemoryStore()
    runtime = await build_engine(settings, store)
    engine = runtime.engine
    engine.use_buckets = rate_limits
    if name == "waterfall_fixed":
        engine.catalogue = replace(engine.catalogue, order=FIXED_ORDER)

    leads = []
    for r in rows:
        try:
            leads.append(normalize(r))
        except InvalidLead:
            pass
    dedupe = name.startswith("waterfall") or name == "rerun_cached"
    if dedupe:
        leads = list({lead.key: lead for lead in leads}.values())

    sem = asyncio.Semaphore(concurrency)

    async def one(i: int, lead: Lead) -> EnrichResult:
        async with sem:
            ctx = RunContext(workflow_id=f"{name}:{i}", batch_id=name, force=not dedupe,
                             only=("apollo",) if name == "apollo_only" else ())
            if name == "all_providers":
                return await _naive_all(engine, lead, ctx)
            return await engine.process(lead, ctx)

    t0 = time.monotonic()
    results = await asyncio.gather(*(one(i, lead) for i, lead in enumerate(leads)))
    wall = time.monotonic() - t0
    await runtime.http.aclose()

    n_rows = len(rows)
    # coverage is per input row: duplicates share their original's answer
    by_key = {r.key: r for r in results}
    row_verified = sum(1 for r in rows if (k := _key(r)) and by_key.get(k) and by_key[k].status == "verified")
    spend = sum(r.cost_usd for r in results)
    lat = [r.latency_ms for r in results]
    calls = sum(len(r.calls) for r in results)
    return {
        "strategy": name, "rows": n_rows, "lookups": len(results), "provider_calls": calls,
        "verified_rows": row_verified, "verified_coverage": round(row_verified / n_rows, 4),
        "risky": sum(r.status == "risky" for r in results), "spend_usd": round(spend, 2),
        "usd_per_verified_lead": round(spend / row_verified, 4) if spend and row_verified else None,
        "cache_hits": sum(r.cache_hit for r in results),
        "cache_savings_usd": round(sum(r.avoided_cost_usd for r in results), 2),
        "p50_ms": _pct(lat, 0.5), "p95_ms": _pct(lat, 0.95), "wall_s": round(wall, 1),
    }, store


def _key(row: dict) -> str | None:
    try:
        return normalize(row).key
    except InvalidLead:
        return None


async def run(rows: list[dict], settings: Settings, rate_limits: bool = False) -> list[dict]:
    out = []
    for name in ("apollo_only", "all_providers", "waterfall_fixed"):
        res, _ = await run_strategy(name, rows, settings, rate_limits=rate_limits)
        out.append(res)
    auto, store = await run_strategy("waterfall_auto", rows, settings, rate_limits=rate_limits)
    out.append(auto)
    rerun, _ = await run_strategy("rerun_cached", rows, settings, store=store, rate_limits=rate_limits)
    out.append(rerun)
    return out


def to_markdown(results: list[dict]) -> str:
    base = results[0]
    head = ("| strategy | provider calls | verified coverage | spend | $ / verified lead | vs apollo_only | "
            "p50 / p95 per lead | batch wall time |\n|---|---:|---:|---:|---:|---:|---:|---:|\n")
    lines = []
    for r in results:
        cpv = r["usd_per_verified_lead"]
        delta = (f"{(cpv / base['usd_per_verified_lead'] - 1) * 100:+.0f}%" if cpv and base["usd_per_verified_lead"]
                 else ("100% cache" if r["cache_hits"] else "n/a"))
        lines.append(
            f"| {r['strategy']} | {r['provider_calls']} | {r['verified_coverage'] * 100:.1f}% | ${r['spend_usd']:.2f} | "
            f"{'$%.4f' % cpv if cpv else '$0 (cache)'} | {delta} | {r['p50_ms']} / {r['p95_ms']} ms | {r['wall_s']} s |")
    return head + "\n".join(lines) + "\n"


def save(results: list[dict], out_dir: Path) -> Path:
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "results.json").write_text(json.dumps(results, indent=2))
    md = out_dir / "results.md"
    md.write_text(to_markdown(results))
    return md
