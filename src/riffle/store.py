"""Persistence: Postgres (asyncpg) for real use, an in-memory twin for tests and benchmarks."""

from __future__ import annotations

import json
import statistics
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Protocol

import asyncpg

from .models import EnrichResult, Lead

SQL_DIR = Path(__file__).resolve().parents[2] / "sql"


class Store(Protocol):
    async def init(self) -> None: ...
    async def close(self) -> None: ...
    async def cache_get(self, key: str) -> dict | None: ...
    async def cache_put(self, key: str, result: EnrichResult, ttl_days: int) -> None: ...
    async def log_calls(self, rows: list[dict]) -> None: ...
    async def provider_stats(self, days: int = 30) -> dict[str, dict]: ...
    async def create_batch(self, batch_id: str, source: str, total: int, unique: int, dups: int, invalid: int) -> bool: ...
    async def record_lead(self, workflow_id: str, batch_id: str | None, lead: Lead, result: EnrichResult) -> None: ...
    async def batch_summary(self, batch_id: str) -> dict | None: ...
    async def dlq_add(self, stage: str, lead: Lead, batch_id: str | None, skip: list[str], error: str, workflow_id: str) -> None: ...
    async def dlq_list(self, status: str = "pending", limit: int = 100) -> list[dict]: ...
    async def dlq_set(self, dlq_id: int, status: str, error: str | None = None) -> None: ...
    async def crm_seen(self, crm: str, key: str, payload_hash: str) -> dict | None: ...
    async def crm_mark(self, crm: str, key: str, payload_hash: str, crm_id: str | None, action: str) -> None: ...
    async def metrics(self) -> dict: ...


def _pct(values: list[float], q: float) -> float | None:
    if not values:
        return None
    if len(values) == 1:
        return float(values[0])
    return float(statistics.quantiles(values, n=100, method="inclusive")[int(q * 100) - 1])


def _div(a: float, b: float) -> float | None:
    return round(a / b, 4) if b else None


# --------------------------------------------------------------------------- Postgres


class PgStore:
    def __init__(self, dsn: str):
        self.dsn = dsn
        self.pool: asyncpg.Pool | None = None

    async def init(self) -> None:
        async def setup(conn: asyncpg.Connection) -> None:
            await conn.set_type_codec("jsonb", encoder=json.dumps, decoder=json.loads, schema="pg_catalog")

        self.pool = await asyncpg.create_pool(self.dsn, min_size=1, max_size=10, init=setup)
        async with self.pool.acquire() as conn:
            await conn.execute("SELECT pg_advisory_lock(727001)")  # several workers starting at once
            try:
                for f in sorted(SQL_DIR.glob("*.sql")):
                    await conn.execute(f.read_text())
            finally:
                await conn.execute("SELECT pg_advisory_unlock(727001)")

    async def close(self) -> None:
        if self.pool:
            await self.pool.close()

    @property
    def p(self) -> asyncpg.Pool:
        assert self.pool is not None, "store not initialised"
        return self.pool

    async def cache_get(self, key: str) -> dict | None:
        row = await self.p.fetchrow(
            """UPDATE enrichment_cache SET hits = hits + 1
               WHERE cache_key = $1 AND expires_at > now()
               RETURNING status, result, cost_usd::float8 AS cost_usd""",
            key,
        )
        return dict(row) if row else None

    async def cache_put(self, key: str, result: EnrichResult, ttl_days: int) -> None:
        await self.p.execute(
            """INSERT INTO enrichment_cache (cache_key, status, result, cost_usd, expires_at)
               VALUES ($1, $2, $3, $4, now() + make_interval(days => $5))
               ON CONFLICT (cache_key) DO UPDATE SET status = EXCLUDED.status, result = EXCLUDED.result,
                 cost_usd = EXCLUDED.cost_usd, created_at = now(), expires_at = EXCLUDED.expires_at, hits = 0""",
            key, result.status, result.to_dict(), result.cost_usd, ttl_days,
        )

    async def log_calls(self, rows: list[dict]) -> None:
        if not rows:
            return
        cols = ["workflow_id", "batch_id", "lead_key", "provider", "position", "outcome", "matched", "verified",
                "http_status", "attempts", "usd_cost", "verify_usd_cost", "latency_ms", "error"]
        await self.p.copy_records_to_table("provider_calls", records=[tuple(r[c] for c in cols) for r in rows], columns=cols)

    async def provider_stats(self, days: int = 30) -> dict[str, dict]:
        rows = await self.p.fetch(
            """SELECT provider, count(*) AS calls, count(*) FILTER (WHERE verified) AS verified,
                      coalesce(sum(usd_cost + verify_usd_cost), 0)::float8 AS spend
               FROM provider_calls WHERE created_at > now() - make_interval(days => $1) AND outcome <> 'error'
               GROUP BY provider""",
            days,
        )
        return {r["provider"]: dict(r) for r in rows}

    async def create_batch(self, batch_id, source, total, unique, dups, invalid) -> bool:
        status = await self.p.execute(
            """INSERT INTO batches (id, source, total_rows, unique_leads, duplicates, invalid_rows)
               VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT (id) DO NOTHING""",
            batch_id, source, total, unique, dups, invalid,
        )
        return status.endswith("1")

    async def record_lead(self, workflow_id, batch_id, lead, result) -> None:
        await self.p.execute(
            """INSERT INTO leads (workflow_id, batch_id, lead_key, input, status, email, confidence, provider,
                 cost_usd, avoided_cost_usd, cache_hit, latency_ms, providers_tried, result)
               VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)
               ON CONFLICT (workflow_id) DO UPDATE SET status = EXCLUDED.status, email = EXCLUDED.email,
                 confidence = EXCLUDED.confidence, provider = EXCLUDED.provider, cost_usd = EXCLUDED.cost_usd,
                 result = EXCLUDED.result, providers_tried = EXCLUDED.providers_tried""",
            workflow_id, batch_id, lead.key, lead.to_dict(), result.status, result.email, result.confidence,
            result.provider, result.cost_usd, result.avoided_cost_usd, result.cache_hit, result.latency_ms,
            [c.provider for c in result.calls], result.to_dict(),
        )

    async def batch_summary(self, batch_id: str) -> dict | None:
        row = await self.p.fetchrow("SELECT * FROM v_batch_summary WHERE batch_id = $1", batch_id)
        return _jsonable(dict(row)) if row else None

    async def dlq_add(self, stage, lead, batch_id, skip, error, workflow_id) -> None:
        await self.p.execute(
            """INSERT INTO dead_letter_queue (stage, lead_key, batch_id, lead, skip_providers, error, workflow_id)
               VALUES ($1,$2,$3,$4,$5,$6,$7)
               ON CONFLICT (stage, lead_key) WHERE status = 'pending'
               DO UPDATE SET attempts = dead_letter_queue.attempts + 1, error = EXCLUDED.error,
                 skip_providers = EXCLUDED.skip_providers, updated_at = now()""",
            stage, lead.key, batch_id, lead.to_dict(), skip, error[:2000], workflow_id,
        )

    async def dlq_list(self, status: str = "pending", limit: int = 100) -> list[dict]:
        rows = await self.p.fetch(
            "SELECT * FROM dead_letter_queue WHERE status = $1 ORDER BY id LIMIT $2", status, limit)
        return [_jsonable(dict(r)) for r in rows]

    async def dlq_set(self, dlq_id: int, status: str, error: str | None = None) -> None:
        await self.p.execute(
            "UPDATE dead_letter_queue SET status = $2, error = coalesce($3, error), updated_at = now() WHERE id = $1",
            dlq_id, status, error)

    async def crm_seen(self, crm, key, payload_hash) -> dict | None:
        row = await self.p.fetchrow(
            "SELECT crm_id, action FROM crm_sync_log WHERE crm=$1 AND lead_key=$2 AND payload_hash=$3", crm, key, payload_hash)
        return dict(row) if row else None

    async def crm_mark(self, crm, key, payload_hash, crm_id, action) -> None:
        await self.p.execute(
            """INSERT INTO crm_sync_log (crm, lead_key, payload_hash, crm_id, action) VALUES ($1,$2,$3,$4,$5)
               ON CONFLICT DO NOTHING""", crm, key, payload_hash, crm_id, action)

    async def metrics(self) -> dict:
        totals = await self.p.fetchrow(
            """SELECT count(*) AS leads,
                 count(*) FILTER (WHERE status='verified') AS verified,
                 count(*) FILTER (WHERE status='risky') AS risky,
                 count(*) FILTER (WHERE status='not_found') AS not_found,
                 count(*) FILTER (WHERE status='failed') AS failed,
                 round(avg((status='verified')::int)::numeric, 4)::float8 AS verified_coverage,
                 coalesce(sum(cost_usd),0)::float8 AS spend_usd,
                 round(sum(cost_usd) / NULLIF(count(*) FILTER (WHERE status='verified'),0), 4)::float8 AS usd_per_verified_lead,
                 count(*) FILTER (WHERE cache_hit) AS cache_hits,
                 coalesce(sum(avoided_cost_usd),0)::float8 AS cache_savings_usd,
                 percentile_cont(0.5) WITHIN GROUP (ORDER BY latency_ms) AS p50_latency_ms,
                 percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms) AS p95_latency_ms
               FROM leads WHERE created_at > now() - interval '30 days'""")
        providers = await self.p.fetch("SELECT * FROM v_provider_roi ORDER BY usd_per_verified NULLS LAST")
        dlq = await self.p.fetchval("SELECT count(*) FROM dead_letter_queue WHERE status='pending'")
        return {"totals": _jsonable(dict(totals)), "providers": [_jsonable(dict(r)) for r in providers], "dlq_pending": dlq}


def _jsonable(d: dict[str, Any]) -> dict[str, Any]:
    out = {}
    for k, v in d.items():
        if isinstance(v, datetime):
            v = v.isoformat()
        elif v is not None and type(v).__name__ == "Decimal":
            v = float(v)
        out[k] = v
    return out


# --------------------------------------------------------------------------- in-memory


class MemoryStore:
    """Same behaviour as PgStore, in dicts. Used by tests, the benchmark, and DATABASE_URL-less runs."""

    def __init__(self) -> None:
        self.cache: dict[str, dict] = {}
        self.calls: list[dict] = []
        self.batches: dict[str, dict] = {}
        self.leads: dict[str, dict] = {}
        self.dlq: list[dict] = []
        self.crm_log: dict[tuple, dict] = {}

    async def init(self) -> None: ...
    async def close(self) -> None: ...

    async def cache_get(self, key: str) -> dict | None:
        e = self.cache.get(key)
        if not e or e["expires_at"] < time.time():
            return None
        e["hits"] += 1
        return {"status": e["status"], "result": e["result"], "cost_usd": e["cost_usd"]}

    async def cache_put(self, key: str, result: EnrichResult, ttl_days: int) -> None:
        self.cache[key] = {"status": result.status, "result": result.to_dict(), "cost_usd": result.cost_usd,
                           "hits": 0, "expires_at": time.time() + ttl_days * 86400}

    async def log_calls(self, rows: list[dict]) -> None:
        now = datetime.now(timezone.utc)
        self.calls.extend({**r, "created_at": now} for r in rows)

    async def provider_stats(self, days: int = 30) -> dict[str, dict]:
        since = datetime.now(timezone.utc) - timedelta(days=days)
        out: dict[str, dict] = defaultdict(lambda: {"calls": 0, "verified": 0, "spend": 0.0})
        for c in self.calls:
            if c["created_at"] < since or c["outcome"] == "error":
                continue
            s = out[c["provider"]]
            s["calls"] += 1
            s["verified"] += int(c["verified"])
            s["spend"] += c["usd_cost"] + c["verify_usd_cost"]
        return dict(out)

    async def create_batch(self, batch_id, source, total, unique, dups, invalid) -> bool:
        if batch_id in self.batches:
            return False
        self.batches[batch_id] = {"batch_id": batch_id, "source": source, "total_rows": total, "unique_leads": unique,
                                  "duplicates": dups, "invalid_rows": invalid, "created_at": time.time()}
        return True

    async def record_lead(self, workflow_id, batch_id, lead, result) -> None:
        self.leads[workflow_id] = {"batch_id": batch_id, "lead_key": lead.key, "result": result, "at": time.time()}

    async def batch_summary(self, batch_id: str) -> dict | None:
        b = self.batches.get(batch_id)
        if not b:
            return None
        rows = [r for r in self.leads.values() if r["batch_id"] == batch_id]
        s = _summarise([r["result"] for r in rows])
        s.update({k: v for k, v in b.items() if k != "created_at"})
        s["done"] = len(rows)
        s["wall_seconds"] = round(max((r["at"] for r in rows), default=b["created_at"]) - b["created_at"], 2)
        return s

    async def dlq_add(self, stage, lead, batch_id, skip, error, workflow_id) -> None:
        for d in self.dlq:
            if d["stage"] == stage and d["lead_key"] == lead.key and d["status"] == "pending":
                d.update(attempts=d["attempts"] + 1, error=error, skip_providers=skip)
                return
        self.dlq.append({"id": len(self.dlq) + 1, "stage": stage, "lead_key": lead.key, "batch_id": batch_id,
                         "lead": lead.to_dict(), "skip_providers": skip, "error": error, "attempts": 1, "status": "pending",
                         "workflow_id": workflow_id})

    async def dlq_list(self, status: str = "pending", limit: int = 100) -> list[dict]:
        return [dict(d) for d in self.dlq if d["status"] == status][:limit]

    async def dlq_set(self, dlq_id: int, status: str, error: str | None = None) -> None:
        for d in self.dlq:
            if d["id"] == dlq_id:
                d["status"] = status
                if error:
                    d["error"] = error

    async def crm_seen(self, crm, key, payload_hash) -> dict | None:
        return self.crm_log.get((crm, key, payload_hash))

    async def crm_mark(self, crm, key, payload_hash, crm_id, action) -> None:
        self.crm_log.setdefault((crm, key, payload_hash), {"crm_id": crm_id, "action": action})

    async def metrics(self) -> dict:
        totals = _summarise([r["result"] for r in self.leads.values()])
        by: dict[str, list[dict]] = defaultdict(list)
        for c in self.calls:
            by[c["provider"]].append(c)
        providers = []
        for name, cs in by.items():
            spend = sum(c["usd_cost"] + c["verify_usd_cost"] for c in cs)
            ver = sum(c["verified"] for c in cs)
            providers.append({
                "provider": name, "calls": len(cs), "matches": sum(c["matched"] for c in cs), "verified": ver,
                "errors": sum(c["outcome"] == "error" for c in cs),
                "match_rate": _div(sum(c["matched"] for c in cs), len(cs)), "verified_rate": _div(ver, len(cs)),
                "spend_usd": round(spend, 4), "usd_per_verified": _div(spend, ver),
                "avg_position": _div(sum(c["position"] for c in cs), len(cs)),
                "p95_latency_ms": _pct([c["latency_ms"] for c in cs], 0.95),
            })
        providers.sort(key=lambda p: p["usd_per_verified"] if p["usd_per_verified"] is not None else 1e9)
        return {"totals": totals, "providers": providers,
                "dlq_pending": sum(d["status"] == "pending" for d in self.dlq)}


def _summarise(results: list[EnrichResult]) -> dict:
    n = len(results)
    verified = sum(r.status == "verified" for r in results)
    spend = sum(r.cost_usd for r in results)
    lat = [r.latency_ms for r in results]
    return {
        "leads": n, "verified": verified,
        "risky": sum(r.status == "risky" for r in results),
        "not_found": sum(r.status == "not_found" for r in results),
        "failed": sum(r.status == "failed" for r in results),
        "verified_coverage": _div(verified, n),
        "spend_usd": round(spend, 4), "usd_per_verified_lead": _div(spend, verified),
        "cache_hits": sum(r.cache_hit for r in results),
        "cache_savings_usd": round(sum(r.avoided_cost_usd for r in results), 4),
        "p50_latency_ms": _pct(lat, 0.5), "p95_latency_ms": _pct(lat, 0.95),
    }


def make_store(dsn: str) -> Store:
    return PgStore(dsn) if dsn else MemoryStore()
