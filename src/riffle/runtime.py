"""Process wiring: build the engine, launch DBOS, declare the queue and workflows.

DBOS replaces n8n here: durable workflows + queue + rate limit live in the same Postgres as the
ledger, inside this Python process. Nothing else to run.
"""

from __future__ import annotations

import asyncio
import hashlib
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

import httpx
from dbos import DBOS, SetWorkflowID

from .crm import build_crm
from .engine import Engine, RunContext
from .models import EnrichResult, Lead
from .providers import build_providers
from .settings import ROOT, Settings, load_catalogue
from .store import Store, make_store

QUEUE = "enrich"
MAX_REPLAY_ATTEMPTS = 5


@dataclass
class Runtime:
    settings: Settings
    http: httpx.AsyncClient
    store: Store
    engine: Engine


_rt: Runtime | None = None


def rt() -> Runtime:
    if _rt is None:
        raise RuntimeError("runtime not started")
    return _rt


async def build_engine(settings: Settings, store: Store | None = None) -> Runtime:
    """Engine without DBOS: tests, benchmark, CLI one-offs."""
    http = httpx.AsyncClient(timeout=settings.http_timeout_seconds, headers={"User-Agent": "riffle/0.1"})
    store = store or make_store(settings.database_url)
    await store.init()
    catalogue = load_catalogue(settings.providers_file)
    providers, verifier = build_providers(settings, catalogue, http)
    engine = Engine(settings, catalogue, providers, verifier, store, crm=build_crm(settings, http))
    return Runtime(settings, http, store, engine)


def _dbos_url(settings: Settings) -> str:
    if settings.dbos_system_url:
        return settings.dbos_system_url
    if settings.database_url:
        return settings.database_url
    path = ROOT / ".dbos" / "riffle.sqlite"
    path.parent.mkdir(exist_ok=True)
    return f"sqlite:///{path}"


async def start(settings: Settings) -> Runtime:
    global _rt
    _rt = await build_engine(settings)
    DBOS(config={"name": "riffle", "system_database_url": _dbos_url(settings), "log_level": "WARNING"})
    DBOS.launch()
    await DBOS.register_queue_async(
        QUEUE,
        worker_concurrency=settings.queue_worker_concurrency,
        limiter={"limit": settings.queue_rate_limit_per_sec, "period": 1.0},
        polling_interval_sec=0.2,
        on_conflict="always_update",
    )
    return _rt


async def stop() -> None:
    global _rt
    DBOS.destroy(workflow_completion_timeout_sec=5)
    if _rt:
        await _rt.store.close()
        await _rt.http.aclose()
    _rt = None


# --------------------------------------------------------------------------- workflows


async def _dbos_step(name: str, fn, *args):
    return await DBOS.run_step_async({"name": name}, fn, *args)


@DBOS.workflow()
async def enrich_workflow(lead: dict, batch_id: str | None, skip: list[str], sync_crm: bool,
                          force: bool = False, record_id: str | None = None) -> dict:
    ctx = RunContext(workflow_id=DBOS.workflow_id or "", batch_id=batch_id, skip=tuple(skip),
                     sync_crm=sync_crm, force=force, record_id=record_id)
    res = await rt().engine.process(Lead.from_dict(lead), ctx, step=_dbos_step)
    return res.to_dict()


def _h(s: str) -> str:
    return hashlib.sha256(s.encode()).hexdigest()[:24]


def single_workflow_id(lead: Lead, idempotency_key: str | None, force: bool) -> str:
    """Same Idempotency-Key, or same person on the same UTC day, = same workflow = no second lookup."""
    if force:
        return f"enrich:{lead.key}:force:{uuid.uuid4().hex[:8]}"
    if idempotency_key:
        return f"enrich:idem:{_h(idempotency_key)}"
    return f"enrich:{lead.key}:{datetime.now(timezone.utc):%Y-%m-%d}"


async def enrich_one(lead: Lead, *, idempotency_key: str | None = None, sync_crm: bool = False,
                     force: bool = False, wait: float | None = None) -> tuple[str, EnrichResult | None]:
    wid = single_workflow_id(lead, idempotency_key, force)
    with SetWorkflowID(wid):
        handle = await DBOS.start_workflow_async(enrich_workflow, lead.to_dict(), None, [], sync_crm, force)
    try:
        out = await asyncio.wait_for(asyncio.shield(handle.get_result()), timeout=wait or rt().settings.sync_wait_seconds)
    except asyncio.TimeoutError:
        return wid, None
    return wid, EnrichResult.from_dict(out)


async def get_result(workflow_id: str) -> tuple[str, EnrichResult | None]:
    """Returns (status, result). status is the DBOS workflow status, or NOT_FOUND."""
    found = await DBOS.list_workflows_async(workflow_ids=[workflow_id])
    if not found:
        return "NOT_FOUND", None
    st = found[0]
    if st.status == "SUCCESS":
        handle = await DBOS.retrieve_workflow_async(workflow_id)
        return st.status, EnrichResult.from_dict(await handle.get_result())
    return st.status, None


async def enqueue_batch(batch_id: str, leads: list[Lead], sync_crm: bool) -> int:
    queue = await DBOS.retrieve_queue_async(QUEUE)
    assert queue is not None
    for lead in leads:
        with SetWorkflowID(f"batch:{batch_id}:{lead.key}"):
            await queue.enqueue_async(enrich_workflow, lead.to_dict(), batch_id, [], sync_crm)
    return len(leads)


async def replay_dlq(limit: int = 100, dry_run: bool = False) -> dict:
    """Re-run pending dead letters. Enrich-stage replays skip providers that already cleanly missed."""
    store = rt().store
    items = await store.dlq_list("pending", limit)
    report = {"pending": len(items), "resolved": 0, "still_failing": 0, "gave_up": 0, "items": []}
    if dry_run:
        report["items"] = [{"id": d["id"], "stage": d["stage"], "skip": d["skip_providers"], "error": d["error"]} for d in items]
        return report

    async def one(d: dict) -> None:
        enrich = d["stage"] == "enrich"
        with SetWorkflowID(f"replay:{d['id']}:{d['attempts']}"):
            handle = await DBOS.start_workflow_async(
                enrich_workflow, d["lead"], d["batch_id"], list(d["skip_providers"]) if enrich else [],
                not enrich, False, d.get("workflow_id"))
        res = EnrichResult.from_dict(await handle.get_result())
        ok = (not res.errored) if enrich else bool(res.crm and res.crm.get("action") != "failed")
        if ok:
            await store.dlq_set(d["id"], "resolved")
            report["resolved"] += 1
        elif d["attempts"] + 1 >= MAX_REPLAY_ATTEMPTS:
            await store.dlq_set(d["id"], "gave_up")
            report["gave_up"] += 1
        else:
            report["still_failing"] += 1
        report["items"].append({"id": d["id"], "stage": d["stage"], "ok": ok, "status": res.status, "email": res.email})

    await asyncio.gather(*(one(d) for d in items))
    return report


def default_sample() -> Path:
    return ROOT / "data" / "sample_leads.csv"
