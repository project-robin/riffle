"""HTTP API. POST /api/v1/enrich is shaped for Clay's HTTP API column: flat JSON in, flat JSON out."""

from __future__ import annotations

import csv
import hashlib
import hmac
import io
import uuid
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Annotated, Any

from fastapi import Body, Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import FileResponse, JSONResponse
from starlette.datastructures import UploadFile

from . import runtime
from .models import Lead, LeadIn
from .normalize import InvalidLead, normalize
from .settings import get_settings

STATIC = Path(__file__).parent / "static"
MAX_BATCH = 5000


@asynccontextmanager
async def lifespan(app: FastAPI):
    await runtime.start(get_settings())
    yield
    await runtime.stop()


app = FastAPI(title="riffle", version="0.1.0", lifespan=lifespan)


def require_key(x_api_key: Annotated[str | None, Header()] = None,
                authorization: Annotated[str | None, Header()] = None) -> None:
    supplied = x_api_key or (authorization or "").removeprefix("Bearer ").strip()
    if not supplied or not any(hmac.compare_digest(supplied, k) for k in get_settings().api_keys):
        raise HTTPException(401, "missing or bad X-API-Key")


Auth = Depends(require_key)


def _lead(raw: dict | LeadIn) -> Lead:
    try:
        return normalize(raw)
    except InvalidLead as e:
        raise HTTPException(422, str(e)) from e


@app.get("/healthz")
async def healthz() -> dict:
    s = runtime.rt().settings
    return {"ok": True, "mode": s.provider_mode, "store": "postgres" if s.database_url else "memory",
            "providers": list(runtime.rt().engine.providers), "crm": s.crm}


@app.post("/api/v1/enrich", dependencies=[Auth])
async def enrich(
    lead_in: Annotated[LeadIn, Body()],
    idempotency_key: Annotated[str | None, Header()] = None,
    sync_crm: bool = False,
    force: bool = False,
) -> Any:
    """Enrich one lead and wait for the answer (up to SYNC_WAIT_SECONDS, then 202 + poll URL)."""
    lead = _lead(lead_in)
    wid, res = await runtime.enrich_one(lead, idempotency_key=idempotency_key, sync_crm=sync_crm, force=force)
    if res is None:
        return JSONResponse(status_code=202, content={"email_status": "processing", "workflow_id": wid,
                                                      "poll": f"/api/v1/enrich/{wid}"})
    if res.key != lead.key:
        raise HTTPException(409, "Idempotency-Key was already used for a different lead")
    return {**res.to_api(), "workflow_id": wid}


@app.get("/api/v1/enrich/{workflow_id}", dependencies=[Auth])
async def enrich_status(workflow_id: str) -> Any:
    status, res = await runtime.get_result(workflow_id)
    if status == "NOT_FOUND":
        raise HTTPException(404, "unknown workflow")
    if res is None:
        return JSONResponse(status_code=202, content={"email_status": "processing", "workflow_status": status})
    return {**res.to_api(), "workflow_id": workflow_id}


def _rows_from_csv(data: bytes) -> list[dict]:
    text = data.decode("utf-8-sig", errors="replace")
    return [dict(r) for r in csv.DictReader(io.StringIO(text))]


@app.post("/api/v1/enrich/batch", dependencies=[Auth])
async def enrich_batch(request: Request, idempotency_key: Annotated[str | None, Header()] = None,
                       sync_crm: bool = False, source: str = "api") -> Any:
    """JSON {"leads": [...]} or a multipart CSV upload (field "file"). Rows are deduped, then queued."""
    ctype = request.headers.get("content-type", "")
    if ctype.startswith("multipart/"):
        form = await request.form()
        upload = form.get("file")
        if not isinstance(upload, UploadFile):
            raise HTTPException(422, "multipart upload needs a 'file' field")
        rows = _rows_from_csv(await upload.read())
        source = upload.filename or "csv"
    else:
        body = await request.json()
        rows = body.get("leads") if isinstance(body, dict) else body
        sync_crm = bool(body.get("sync_crm", sync_crm)) if isinstance(body, dict) else sync_crm
    if not isinstance(rows, list) or not rows:
        raise HTTPException(422, "no leads")
    if len(rows) > MAX_BATCH:
        raise HTTPException(413, f"max {MAX_BATCH} leads per batch")

    unique: dict[str, Lead] = {}
    invalid = 0
    for r in rows:
        try:
            lead = normalize(r)
        except (InvalidLead, ValueError):
            invalid += 1
            continue
        unique.setdefault(lead.key, lead)
    batch_id = ("b_" + hashlib.sha256(idempotency_key.encode()).hexdigest()[:16]) if idempotency_key else "b_" + uuid.uuid4().hex[:16]
    dups = len(rows) - invalid - len(unique)
    created = await runtime.rt().store.create_batch(batch_id, source, len(rows), len(unique), dups, invalid)
    enqueued = await runtime.enqueue_batch(batch_id, list(unique.values()), sync_crm) if created else 0
    return {"batch_id": batch_id, "total_rows": len(rows), "unique_leads": len(unique), "duplicates": dups,
            "invalid_rows": invalid, "enqueued": enqueued, "replayed_request": not created,
            "status_url": f"/api/v1/batches/{batch_id}"}


@app.get("/api/v1/batches/{batch_id}", dependencies=[Auth])
async def batch_status(batch_id: str) -> Any:
    s = await runtime.rt().store.batch_summary(batch_id)
    if not s:
        raise HTTPException(404, "unknown batch")
    return s


@app.get("/api/v1/metrics", dependencies=[Auth])
async def metrics() -> Any:
    m = await runtime.rt().store.metrics()
    m["waterfall_order"] = await runtime.rt().engine.order()
    return m


@app.get("/api/v1/dlq", dependencies=[Auth])
async def dlq(status: str = "pending", limit: Annotated[int, Query(le=1000)] = 100) -> Any:
    return await runtime.rt().store.dlq_list(status, limit)


@app.post("/api/v1/dlq/replay", dependencies=[Auth])
async def dlq_replay(limit: Annotated[int, Query(le=1000)] = 100, dry_run: bool = False) -> Any:
    return await runtime.replay_dlq(limit=limit, dry_run=dry_run)


@app.get("/", include_in_schema=False)
async def dashboard() -> FileResponse:
    return FileResponse(STATIC / "index.html")
