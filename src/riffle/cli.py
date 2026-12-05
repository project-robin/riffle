"""`riffle` command line.

  riffle serve                     run the API (DBOS workers start inside it)
  riffle sample [--n 500]          write a synthetic lead CSV to data/sample_leads.csv
  riffle bench  [--csv FILE]       compare strategies on simulated providers, write bench/results.md
  riffle run-csv FILE [--out F]    enrich a CSV in-process (no server), write results next to it
  riffle replay-dlq [--dry-run]    ask the running server to replay the dead-letter queue
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import json
import sys
from pathlib import Path

import httpx

from .settings import ROOT, get_settings


def _serve(a: argparse.Namespace) -> None:
    import uvicorn

    uvicorn.run("riffle.api:app", host=a.host, port=a.port, reload=a.reload)


def _sample(a: argparse.Namespace) -> None:
    from .sample import generate, write_csv

    out = Path(a.out)
    write_csv(generate(a.n, a.dup_rate, a.seed), out)
    print(f"wrote {a.n} synthetic leads to {out}")


def _bench(a: argparse.Namespace) -> None:
    from . import bench
    from .sample import generate, read_csv

    s = get_settings().model_copy(update={"provider_mode": "mock", "database_url": "", "crm": "none",
                                          "mock_latency_scale": a.latency_scale})
    rows = read_csv(Path(a.csv)) if a.csv else generate(a.n, 0.08, 7)
    print(f"benchmarking {len(rows)} rows on simulated providers (latency scale {a.latency_scale}) ...", file=sys.stderr)
    results = asyncio.run(bench.run(rows, s, rate_limits=a.rate_limits))
    md = bench.save(results, ROOT / "bench")
    print(bench.to_markdown(results))
    print(f"saved {md}", file=sys.stderr)


def _run_csv(a: argparse.Namespace) -> None:
    from .engine import RunContext
    from .normalize import InvalidLead, normalize
    from .runtime import build_engine
    from .sample import read_csv

    async def go() -> None:
        rt = await build_engine(get_settings())
        rows = read_csv(Path(a.file))
        sem = asyncio.Semaphore(a.concurrency)

        async def one(i: int, row: dict) -> dict:
            try:
                lead = normalize(row)
            except InvalidLead as e:
                return {**row, "email": "", "email_status": f"invalid_row: {e}"}
            async with sem:
                res = await rt.engine.process(lead, RunContext(workflow_id=f"csv:{Path(a.file).name}:{i}:{lead.key}"))
            api = res.to_api()
            return {**row, **{k: api[k] for k in ("email", "email_status", "confidence", "provider", "cost_usd", "cache_hit")}}

        out_rows = await asyncio.gather(*(one(i, r) for i, r in enumerate(rows)))
        out = Path(a.out or Path(a.file).with_suffix(".enriched.csv"))
        with out.open("w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(out_rows[0]))
            w.writeheader()
            w.writerows(out_rows)
        print(json.dumps(await rt.store.metrics(), indent=2, default=str))
        print(f"wrote {out}", file=sys.stderr)
        await rt.store.close()
        await rt.http.aclose()

    asyncio.run(go())


def _replay(a: argparse.Namespace) -> None:
    key = next(iter(get_settings().api_keys))
    r = httpx.post(f"{a.url.rstrip('/')}/api/v1/dlq/replay", params={"limit": a.limit, "dry_run": a.dry_run},
                   headers={"X-API-Key": key}, timeout=600)
    r.raise_for_status()
    print(json.dumps(r.json(), indent=2))


def main() -> None:
    p = argparse.ArgumentParser(prog="riffle")
    sub = p.add_subparsers(dest="cmd", required=True)

    s = sub.add_parser("serve")
    s.add_argument("--host", default="127.0.0.1")
    s.add_argument("--port", type=int, default=8010)
    s.add_argument("--reload", action="store_true")
    s.set_defaults(fn=_serve)

    s = sub.add_parser("sample")
    s.add_argument("--n", type=int, default=500)
    s.add_argument("--dup-rate", type=float, default=0.08)
    s.add_argument("--seed", type=int, default=7)
    s.add_argument("--out", default=str(ROOT / "data" / "sample_leads.csv"))
    s.set_defaults(fn=_sample)

    s = sub.add_parser("bench")
    s.add_argument("--csv")
    s.add_argument("--n", type=int, default=500)
    s.add_argument("--latency-scale", type=float, default=1.0)
    s.add_argument("--rate-limits", action="store_true", help="apply the per-provider token buckets")
    s.set_defaults(fn=_bench)

    s = sub.add_parser("run-csv")
    s.add_argument("file")
    s.add_argument("--out")
    s.add_argument("--concurrency", type=int, default=20)
    s.set_defaults(fn=_run_csv)

    s = sub.add_parser("replay-dlq")
    s.add_argument("--url", default="http://127.0.0.1:8010")
    s.add_argument("--limit", type=int, default=100)
    s.add_argument("--dry-run", action="store_true")
    s.set_defaults(fn=_replay)

    a = p.parse_args()
    a.fn(a)


if __name__ == "__main__":
    main()
