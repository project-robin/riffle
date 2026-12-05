from __future__ import annotations

from datetime import datetime, timezone

from riffle.crm import MockCRM
from riffle.engine import RunContext
from riffle.models import Lead

from conftest import Scripted, TableVerifier, make_engine, pcfg

OK = {"email": "ava.patel@northlabs.example", "hint": "verified"}


def ctx(i: str = "w1", **kw) -> RunContext:
    return RunContext(workflow_id=i, **kw)


async def test_short_circuits_on_first_verified(lead):
    a, b = Scripted("a", OK), Scripted("b", OK)
    eng = make_engine({"a": a, "b": b}, order=["a", "b"])
    res = await eng.process(lead, ctx())
    assert res.status == "verified" and res.provider == "a"
    assert (a.calls, b.calls) == (1, 0)  # b never billed
    assert res.cost_usd == round(0.02 + 0.003, 5)


async def test_risky_keeps_looking_then_falls_back(lead):
    v = TableVerifier({"guess@northlabs.example": "catch_all"})
    a = Scripted("a", {"email": "guess@northlabs.example"})
    b = Scripted("b", "miss")
    eng = make_engine({"a": a, "b": b}, verifier=v, order=["a", "b"])
    res = await eng.process(lead, ctx())
    assert b.calls == 1                       # catch-all did not stop the waterfall
    assert res.status == "risky" and res.email == "guess@northlabs.example"


async def test_invalid_email_is_not_returned(lead):
    v = TableVerifier({"wrong@northlabs.example": "invalid"})
    eng = make_engine({"a": Scripted("a", {"email": "wrong@northlabs.example"}), "b": Scripted("b", OK)},
                      verifier=v, order=["a", "b"])
    res = await eng.process(lead, ctx())
    assert res.email == OK["email"] and res.provider == "b"


async def test_misses_are_free_and_negative_cached(lead):
    a = Scripted("a", "miss")
    eng = make_engine({"a": a})
    res = await eng.process(lead, ctx())
    assert res.status == "not_found" and res.cost_usd == 0
    again = await eng.process(lead, ctx("w2"))
    assert again.cache_hit and a.calls == 1


async def test_cache_hit_costs_nothing_and_reports_savings(lead):
    a = Scripted("a", OK)
    eng = make_engine({"a": a})
    first = await eng.process(lead, ctx("w1"))
    second = await eng.process(lead, ctx("w2"))
    assert a.calls == 1
    assert second.cache_hit and second.cost_usd == 0 and second.avoided_cost_usd == first.cost_usd
    assert second.email == first.email


async def test_force_bypasses_cache(lead):
    a = Scripted("a", OK)
    eng = make_engine({"a": a})
    await eng.process(lead, ctx("w1"))
    await eng.process(lead, ctx("w2", force=True))
    assert a.calls == 2


async def test_errors_go_to_dlq_and_replay_skips_clean_misses(lead):
    a, b = Scripted("a", "miss"), Scripted("b", "error")
    eng = make_engine({"a": a, "b": b}, order=["a", "b"])
    res = await eng.process(lead, ctx())
    assert res.status == "failed"
    assert b.calls == 3                                   # retried before giving up
    dlq = await eng.store.dlq_list()
    assert len(dlq) == 1 and dlq[0]["skip_providers"] == ["a"] and dlq[0]["workflow_id"] == "w1"
    assert await eng.store.cache_get(lead.key) is None    # failures are never cached

    b.answer = OK                                          # provider recovers
    replay = await eng.process(lead, ctx("replay:1", skip=tuple(dlq[0]["skip_providers"]), record_id="w1"))
    assert replay.status == "verified" and a.calls == 1   # a was not paid again
    assert list(eng.store.leads) == ["w1"]                # replay overwrote the failed row


async def test_permanent_error_is_not_retried(lead):
    a = Scripted("a", "permanent")
    eng = make_engine({"a": a})
    res = await eng.process(lead, ctx())
    assert a.calls == 1 and res.status == "failed"


async def test_existing_email_is_verified_before_buying(lead):
    a = Scripted("a", OK)
    eng = make_engine({"a": a})
    with_email = Lead(**{**lead.to_dict(), "email": "ava@northlabs.example"})
    res = await eng.process(with_email, ctx())
    assert res.provider == "input" and a.calls == 0 and res.cost_usd == 0.003


async def test_ledger_has_one_row_per_call(lead):
    eng = make_engine({"a": Scripted("a", "miss"), "b": Scripted("b", OK)}, order=["a", "b"])
    await eng.process(lead, ctx())
    rows = eng.store.calls
    assert [(r["provider"], r["position"], r["outcome"]) for r in rows] == [("a", 1, "miss"), ("b", 2, "verified")]
    m = await eng.store.metrics()
    assert m["totals"]["verified"] == 1 and m["totals"]["usd_per_verified_lead"] == 0.023


async def test_auto_order_is_cost_per_verified_and_learns_from_ledger():
    configs = {"cheap": pcfg("cheap", usd=0.01, prior=0.4), "pricey": pcfg("pricey", usd=0.05, prior=0.5)}
    eng = make_engine({"cheap": Scripted("cheap", "miss"), "pricey": Scripted("pricey", OK)}, configs=configs)
    assert await eng.order() == ["cheap", "pricey"]
    # the ledger shows "cheap" never verifies: after enough calls it drops to second place
    eng.store.calls = [{"provider": "cheap", "outcome": "miss", "verified": False, "usd_cost": 0.0,
                        "verify_usd_cost": 0.0, "created_at": datetime.now(timezone.utc)}] * 2000
    eng._order = (0.0, [])
    assert await eng.order() == ["pricey", "cheap"]


async def test_crm_sync_is_idempotent(lead):
    crm = MockCRM()
    eng = make_engine({"a": Scripted("a", OK)}, crm=crm)
    r1 = await eng.process(lead, ctx("w1", sync_crm=True))
    r2 = await eng.process(lead, ctx("w2", sync_crm=True))
    assert r1.crm["action"] == "created" and r2.crm["action"] == "unchanged"
    assert len(crm.records) == 1


async def test_risky_not_pushed_to_crm_by_default(lead):
    crm = MockCRM()
    v = TableVerifier({"g@northlabs.example": "catch_all"})
    eng = make_engine({"a": Scripted("a", {"email": "g@northlabs.example"})}, verifier=v, crm=crm)
    res = await eng.process(lead, ctx(sync_crm=True))
    assert res.status == "risky" and res.crm is None and not crm.records
