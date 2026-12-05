# Riffle

> A *riffle* is the row of ridges in a gold sluice that lets the gravel wash past and catches the gold.
> To riffle is also to flip through a stack fast. This does both with email providers.

A cost-optimized, multi-provider contact enrichment waterfall. You send it a person (name + company
domain, or a LinkedIn URL). It tries enrichment providers in order of **expected cost per verified email**,
verifies every address it finds, stops at the first deliverable one, and records the cost of every call in
a Postgres ledger. Clay can call it as a custom provider through `POST /api/v1/enrich`.

What it adds over a plain script:

| | |
|---|---|
| **30-day Postgres cache + idempotency keys** | The same person is never paid for twice. A webhook that fires 3 times maps to one durable workflow and 0 extra provider calls. Misses are cached for 7 days. |
| **SQL cost ledger** | Every provider call is a row in `provider_calls` (`provider, outcome, matched, verified, usd_cost, latency_ms, ...`). Views: `v_provider_roi`, `v_daily_unit_economics`, `v_batch_summary`. |
| **Self-tuning order** | The router ranks providers by cost / P(verified), blending your price list with the last 30 days of the ledger. A provider that stops finding emails moves down by itself. |
| **Token buckets + backoff + DLQ** | Per-provider token buckets, full-jitter exponential backoff, `Retry-After` honoured. Leads whose providers errored go to `dead_letter_queue`. Replay retries only the providers that failed. |
| **Durable workflows** | Each lead is a DBOS workflow and each provider call is a checkpointed step. Kill the process mid-batch: on restart it resumes after the last finished call. |
| **Clay-compatible endpoint** | Flat JSON in and out, `X-API-Key` auth, accepts Clay/HubSpot/CSV column names. |
| **CRM upsert** | HubSpot (batch upsert keyed on email) or Salesforce (PATCH upsert on an External ID). A payload hash skips writes that would change nothing. |

## Results (simulated providers, not real vendor data)

500 synthetic rows (8% duplicates in different formats), four simulated providers with overlapping
coverage, catch-all domains, transient 5xx errors and realistic latency. Prices and hit rates are
assumptions in [`config/providers.yaml`](config/providers.yaml). Reproduce with `make bench`.

| strategy | provider calls | verified coverage | spend | $ / verified lead | p50 / p95 per lead |
|---|---:|---:|---:|---:|---:|
| Apollo only | 500 | 51.8% | $10.49 | $0.0405 | 426 / 914 ms |
| every provider on every row | 2000 | 75.8% | $26.92 | $0.0710 | 980 / 1837 ms |
| waterfall, brand-name order | 974 | 75.8% | $14.57 | $0.0384 | 883 / 2920 ms |
| **waterfall, cost-ranked (default)** | 1059 | **75.8%** | **$12.10** | **$0.0319** | 1388 / 3031 ms |
| same list again (cache) | 0 | 75.8% | $0.00 | $0 | 0 ms |

What this shows:

- **Same coverage as calling every provider, for 55% less spend** ($12.10 vs $26.92).
- **+24 points of verified coverage over a single vendor**, at 21% lower cost per verified lead.
- Ranking by cost per verified email saves 17% over a brand-name order with the same providers.
- **The price is latency.** A sequential waterfall is slower per lead than parallel calls. For batch work
  that is the right trade. For live form fills, consider a 2-provider parallel first step.

**About the 90% figure.** In this simulation, verified coverage depends far more on the list and the
vendors than on the engine:

| assumption | single vendor | waterfall |
|---|---:|---:|
| vendors overlap (ρ=0.35), 8% catch-all domains (default) | 51.8% | 75.8% |
| vendors fully independent, 8% catch-all | 55.0% | 84.8% |
| vendors fully independent, no catch-all domains | 60.8% | 93.8% |

Catch-all domains can never be *verified*, only "risky". Each extra vendor adds coverage only where its
data differs from the others. Run your own list in live mode before you quote a number.

**Crash test** (real Postgres + DBOS): 300-lead batch, `kill -9` with 87 done, 25 in flight and 188 queued.
After restart all 300 finished, with **0 duplicate provider calls** in the ledger. The guarantee is
per step: a request in flight at the instant of the crash can be sent again; a finished one never is.

## Why DBOS instead of n8n / Make

The orchestration is plain Python on [DBOS Transact](https://docs.dbos.dev) (3.7). It is a library, not a
server. Workflows, queues, rate limits and checkpoints live in the same Postgres as the ledger.

| | DBOS (used) | n8n / Make | Temporal | Windmill | Trigger.dev / Inngest |
|---|---|---|---|---|---|
| Extra services to run | none | n8n + its DB | server cluster | server + workers | hosted service or server |
| Python-native | yes | JS nodes, Python via HTTP | yes | yes | TypeScript-first |
| Per-call checkpoint (no re-billing after crash) | yes | no | yes | partial | yes |
| Queue rate limit + dedupe by ID | built in | manual | manual | partial | built in |
| Fits a 5 GB laptop next to other work | runs inside the API process | heavy | heavy | medium | n/a |

You lose n8n's visual canvas. In exchange you get code review, tests, and a crash-safe engine that
runs anywhere Python and Postgres run (local Docker, Supabase, a small VM). For a run history UI, use
the SQL views and the dashboard, or connect DBOS's Conductor console (set `conductor_key`).

## Architecture

```mermaid
flowchart LR
    A[Clay HTTP column / webhook / CSV] -->|POST /api/v1/enrich| B[FastAPI]
    A -->|POST /api/v1/enrich/batch| B
    B --> N[normalize + dedupe key]
    N -->|workflow id = idempotency key| Q[[DBOS queue<br/>concurrency + rate limit]]
    Q --> W{{enrich workflow}}
    W -->|step| C[(enrichment_cache<br/>30d / 7d negative)]
    W -->|step per provider<br/>token bucket + retry| P1[1st: cheapest per verified]
    P1 -->|miss / risky| P2[2nd] --> P3[3rd] --> P4[4th]
    P1 & P2 & P3 & P4 --> V[verify: MX / SMTP / API<br/>catch-all detection]
    V -->|verified: stop| R[result]
    W --> L[(provider_calls ledger)]
    W -->|errors| D[(dead_letter_queue)] -->|replay: failed providers only| Q
    R -->|step, payload-hash idempotent| CRM[HubSpot / Salesforce upsert]
    L --> VW[v_provider_roi<br/>v_daily_unit_economics<br/>v_batch_summary] --> UI[dashboard /]
```

## Quickstart

```bash
uv sync
cp .env.example .env          # mock providers, Postgres on :5434
make up                       # Postgres 17 (256 MB cap)
make serve                    # API + DBOS workers on http://127.0.0.1:8010
make test                     # 40 tests: unit, provider adapters (HTTP mocked), API through DBOS
make bench                    # writes bench/results.md
```

Open http://127.0.0.1:8010/ for the dashboard (it asks for the API key once).
No Docker? Leave `DATABASE_URL` empty: an in-memory store plus a SQLite file for DBOS, fine for a quick look.

```bash
K="X-API-Key: dev-key-change-me"
# one lead (exactly what Clay sends)
curl -s localhost:8010/api/v1/enrich -H "$K" -H 'content-type: application/json' \
  -d '{"first_name":"Ava","last_name":"Patel","company_domain":"northlabs.example"}'
# a CSV batch: deduped, queued, durable
curl -s localhost:8010/api/v1/enrich/batch -H "$K" -F file=@data/sample_leads.csv
curl -s localhost:8010/api/v1/batches/<batch_id> -H "$K"
# unit economics, DLQ, replay
curl -s localhost:8010/api/v1/metrics -H "$K"
curl -s localhost:8010/api/v1/dlq -H "$K"
uv run riffle replay-dlq            # or the "Replay now" button on the dashboard
```

DLQ demo: set `MOCK_OUTAGE=hunter,apollo` in `.env`, restart, run a batch, clear it, restart, replay.

## API

| method | path | |
|---|---|---|
| POST | `/api/v1/enrich` | One lead, waits up to `SYNC_WAIT_SECONDS` (25 s), then returns `202` + poll URL. `?sync_crm=true` upserts to the CRM, `?force=true` skips the cache. Optional `Idempotency-Key` header; reusing it for a different lead returns `409`. |
| GET | `/api/v1/enrich/{workflow_id}` | Poll a `202`. |
| POST | `/api/v1/enrich/batch` | `{"leads":[...], "sync_crm":false}` or multipart CSV (`file`). Up to 5000 rows. Same `Idempotency-Key` = same batch, nothing re-queued. |
| GET | `/api/v1/batches/{id}` | Progress + unit economics for the batch. |
| GET | `/api/v1/metrics` | Totals, provider ROI, current waterfall order, DLQ size. |
| GET / POST | `/api/v1/dlq`, `/api/v1/dlq/replay` | List / replay dead letters (`?dry_run=true`). |

Accepted input names: `first_name|firstName|first`, `last_name|lastName`, `full_name|name`,
`company_domain|domain|website|company_website`, `company_name|company`, `linkedin_url|linkedin`,
`email` (verified first, before any provider is paid). Response fields: `email, email_status
(verified|risky|not_found|failed), verified, confidence, provider, cost_usd, cache_hit, avoided_cost_usd,
providers_tried, title, linkedin_url, latency_ms, lead_key, workflow_id`.

## Calling it from Clay

**Live setup (tested 2026-12-03).** `make serve` + `make tunnel` expose the engine at
`https://gtm-waterfall.antstudio.tech` through a remotely managed Cloudflare Tunnel (`gtm-waterfall`,
proxied CNAME on antstudio.tech). The Clay workflow **GTM Waterfall Engine – enrich via HTTP**
(manual trigger `first_name, last_name, company_domain` → Clay's HTTP API action → `POST /api/v1/enrich`)
was built from the Clay CLI and run from Clay: HTTP 200, verified email returned. A second run with the
same person in different formatting hit the same workflow and made 0 new provider calls.

```bash
echo '{"first_name":"Maya","last_name":"Rossi","company_domain":"harborai.example"}' \
  | clay workflows runs test wf_0tpgzjceJYMWDZHXvbP --inputs -
```

### In a Clay table instead

Clay must reach the engine over HTTPS: use the tunnel above, `cf tunnels quick-start http://localhost:8010`
for a throwaway `trycloudflare.com` URL, or deploy to a small VM.

In a Clay table: **Add enrichment → HTTP API**, then:

- **Method** `POST` · **Endpoint** `https://gtm-waterfall.antstudio.tech/api/v1/enrich`
- **Headers** `X-API-Key: <one of RIFFLE_API_KEYS>` and `Content-Type: application/json`
- **Body** (type `/` to insert columns):
  ```json
  {"first_name": "/First Name", "last_name": "/Last Name", "company_domain": "/Company Domain", "linkedin_url": "/LinkedIn Profile"}
  ```
- **Rate limit** about 10 requests per second (the engine paces each provider anyway).
- After a test run, map `email`, `email_status`, `confidence`, `provider` and `cost_usd` to columns.
  Use a run condition such as `email_status` is empty, so re-runs only touch new rows.

Re-running a Clay cell the same day returns the same workflow result. On later days it is a cache hit
at $0. Both show in the ledger.

**Clay CLI.** Clay's official CLI (July 2026) installs as a coding-agent plugin:
`/plugin marketplace add clay-run/agent-plugins`, `/plugin install clay@clay-plugins`, then `clay login`
(`clay login --device` on a headless box). It can run functions/routines, search, and read table rows.
It **cannot** create tables or add an HTTP API column, so the column setup above stays a one-time UI step.

## Going live

1. Put keys in `.env` (`APOLLO_API_KEY`, `PROSPEO_API_KEY`, `HUNTER_API_KEY`, optional
   `MILLIONVERIFIER_API_KEY`) and set `PROVIDER_MODE=live`. Only providers with keys are used.
   The pattern guesser is enabled only when guesses can be checked (verifier key or `SMTP_PROBE=true`).
2. Set your real prices in `config/providers.yaml`. The ranking is only as good as these numbers until
   the ledger has data.
3. CRM: `CRM=hubspot` + `HUBSPOT_TOKEN` (private app, `crm.objects.contacts.write`), or
   `CRM=salesforce` + instance URL + token, and create the External ID field (`Riffle_Key__c`, or whatever `SF_EXTERNAL_ID_FIELD` names) first.
4. Start with `curl ... /api/v1/enrich` on 5 known leads and compare with the provider dashboards.

Live adapters follow the providers' current docs (Apollo `people/match`, Prospeo `enrich-person`,
Hunter `email-finder`, HubSpot `batch/upsert`). They are covered by HTTP-mocked tests, but have
**not yet been run against real accounts**. Expect small field-mapping fixes on first contact.

## SQL you will want

```sql
SELECT * FROM v_provider_roi ORDER BY usd_per_verified;       -- which vendor earns its price
SELECT * FROM v_daily_unit_economics ORDER BY day DESC;       -- coverage, $/verified lead, cache savings
SELECT * FROM v_batch_summary ORDER BY created_at DESC;       -- per upload, with p50/p95 and wall time
-- leads each provider rescued after the earlier ones missed
SELECT provider, position, count(*) FROM provider_calls WHERE verified GROUP BY 1, 2 ORDER BY 2;
```

## Limits worth knowing

- Token buckets are per process. With several API processes, divide the rates, or rely on the DBOS
  queue limiter (global, Postgres-backed).
- Person identity is LinkedIn slug, else first+last+domain, else email. One person sent with and without
  a LinkedIn URL gets two keys.
- Same-day idempotency is by workflow ID. Two *different* requests for the same new person arriving in
  the same instant can both miss the cache.
- The mock world is a model. It shows the mechanics (ordering, short-circuit, dedupe, cache), not
  any vendor's real hit rate.

## Layout

```
config/providers.yaml     prices, rate limits, priors, mock world
sql/                      schema + ledger views (applied on start, idempotent)
src/riffle/
  engine.py               waterfall, ordering, cache/DLQ/CRM pipeline
  runtime.py              DBOS launch, queue, workflows, replay
  api.py                  FastAPI endpoints + dashboard
  providers.py            Apollo, Prospeo, Hunter, pattern+verify, mock world
  verify.py               MX, SMTP probe, MillionVerifier, classification
  ratelimit.py            token bucket, backoff, error types
  store.py                Postgres store + in-memory twin
  crm.py, normalize.py, models.py, bench.py, sample.py, cli.py
tests/                    40 tests
bench/results.md          latest benchmark
```
