"""End-to-end through FastAPI + DBOS (SQLite system DB, in-memory store, simulated providers)."""

from __future__ import annotations

import time

import pytest
from fastapi.testclient import TestClient

from riffle import settings as settings_mod

KEY = {"X-API-Key": "test-key"}
LEAD = {"first_name": "Ava", "last_name": "Patel", "company_domain": "https://www.northlabs.example/"}


@pytest.fixture(scope="module")
def client(tmp_path_factory):
    mp = pytest.MonkeyPatch()
    db = tmp_path_factory.mktemp("dbos") / "sys.sqlite"
    for k, v in {"RIFFLE_API_KEYS": "test-key", "DATABASE_URL": "", "DBOS_SYSTEM_URL": f"sqlite:///{db}",
                 "PROVIDER_MODE": "mock", "MOCK_LATENCY_SCALE": "0", "MOCK_ERROR_RATE": "0", "CRM": "mock",
                 "RETRY_BASE_SECONDS": "0.001", "MOCK_OUTAGE": ""}.items():
        mp.setenv(k, v)
    settings_mod.get_settings.cache_clear()
    from riffle.api import app

    with TestClient(app) as c:
        yield c
    mp.undo()
    settings_mod.get_settings.cache_clear()


def calls_logged() -> int:
    from riffle import runtime

    return len(runtime.rt().store.calls)  # type: ignore[attr-defined]


def test_auth_required(client):
    assert client.post("/api/v1/enrich", json=LEAD).status_code == 401
    assert client.post("/api/v1/enrich", json=LEAD, headers={"X-API-Key": "nope"}).status_code == 401


def test_bad_lead_is_422(client):
    assert client.post("/api/v1/enrich", json={"company_name": "x"}, headers=KEY).status_code == 422


def test_enrich_is_idempotent_per_day(client):
    r1 = client.post("/api/v1/enrich", json=LEAD, headers=KEY)
    assert r1.status_code == 200, r1.text
    body = r1.json()
    assert set(body) >= {"email", "email_status", "verified", "confidence", "provider", "cost_usd", "workflow_id"}
    n = calls_logged()
    # the "webhook fires three times" case: same workflow, zero new provider calls
    for _ in range(3):
        r = client.post("/api/v1/enrich", json={**LEAD, "first_name": " ava "}, headers=KEY)
        assert r.json()["workflow_id"] == body["workflow_id"]
    assert calls_logged() == n


def test_idempotency_key_reuse_with_other_lead_is_409(client):
    h = {**KEY, "Idempotency-Key": "clay-row-42"}
    assert client.post("/api/v1/enrich", json=LEAD, headers=h).status_code == 200
    other = {"first_name": "Liam", "last_name": "Kim", "company_domain": "bluepay.example"}
    assert client.post("/api/v1/enrich", json=other, headers=h).status_code == 409


def test_clay_style_aliases(client):
    r = client.post("/api/v1/enrich", headers=KEY,
                    json={"First Name": "x", "firstName": "Maya", "lastName": "Rossi", "website": "harborai.example"})
    assert r.status_code == 200 and r.json()["lead_key"]


def test_batch_dedupes_and_completes(client):
    rows = [LEAD, {**LEAD, "first_name": "AVA"}, {"first_name": "Noah", "last_name": "Silva", "domain": "pinebio.example"},
            {"company_name": "no person"}]
    h = {**KEY, "Idempotency-Key": "batch-1"}
    r = client.post("/api/v1/enrich/batch", json={"leads": rows, "sync_crm": True}, headers=h)
    b = r.json()
    assert (b["total_rows"], b["unique_leads"], b["duplicates"], b["invalid_rows"]) == (4, 2, 1, 1)
    again = client.post("/api/v1/enrich/batch", json={"leads": rows}, headers=h).json()
    assert again["replayed_request"] and again["enqueued"] == 0 and again["batch_id"] == b["batch_id"]
    for _ in range(100):
        s = client.get(b["status_url"], headers=KEY).json()
        if s["done"] == 2:
            break
        time.sleep(0.1)
    assert s["done"] == 2


def test_csv_upload(client):
    csv = "first_name,last_name,company_domain\nKai,Lind,orbitpay.example\nKai,Lind,ORBITPAY.example\n"
    r = client.post("/api/v1/enrich/batch", files={"file": ("leads.csv", csv, "text/csv")}, headers=KEY)
    assert r.status_code == 200 and r.json()["unique_leads"] == 1


def test_metrics_and_dlq_replay(client, monkeypatch):
    from riffle import runtime

    s = runtime.rt().settings
    monkeypatch.setattr(s, "mock_outage", ",".join(runtime.rt().engine.providers))  # every provider down
    lead = {"first_name": "Zoe", "last_name": "Varga", "company_domain": "kitedata.example"}
    r = client.post("/api/v1/enrich", json=lead, headers=KEY).json()
    assert r["email_status"] == "failed"
    assert len(client.get("/api/v1/dlq", headers=KEY).json()) == 1

    monkeypatch.setattr(s, "mock_outage", "")  # providers recover
    rep = client.post("/api/v1/dlq/replay", headers=KEY).json()
    assert rep["resolved"] == 1 and client.get("/api/v1/dlq", headers=KEY).json() == []

    m = client.get("/api/v1/metrics", headers=KEY).json()
    assert m["totals"]["leads"] >= 3 and m["providers"] and m["waterfall_order"]
