-- riffle schema. Idempotent: safe to run on every start.
-- DBOS keeps its own workflow/queue tables in the "dbos" schema of the same database.

CREATE TABLE IF NOT EXISTS batches (
    id            text PRIMARY KEY,
    source        text,
    total_rows    int  NOT NULL,
    unique_leads  int  NOT NULL,
    duplicates    int  NOT NULL,
    invalid_rows  int  NOT NULL DEFAULT 0,
    created_at    timestamptz NOT NULL DEFAULT now()
);

-- One row per enrichment run (a DBOS workflow). Batch rows and single API calls both land here.
CREATE TABLE IF NOT EXISTS leads (
    workflow_id       text PRIMARY KEY,
    batch_id          text REFERENCES batches(id),
    lead_key          text NOT NULL,
    input             jsonb NOT NULL,
    status            text NOT NULL CHECK (status IN ('verified','risky','not_found','failed')),
    email             text,
    confidence        numeric(4,2),
    provider          text,
    cost_usd          numeric(10,5) NOT NULL DEFAULT 0,
    avoided_cost_usd  numeric(10,5) NOT NULL DEFAULT 0,
    cache_hit         boolean NOT NULL DEFAULT false,
    latency_ms        int,
    providers_tried   text[] NOT NULL DEFAULT '{}',
    result            jsonb NOT NULL,
    created_at        timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS leads_batch_idx   ON leads (batch_id);
CREATE INDEX IF NOT EXISTS leads_created_idx ON leads (created_at);

-- 30-day cache of finished lookups, keyed by person (lead_key). Negative results get a shorter TTL.
CREATE TABLE IF NOT EXISTS enrichment_cache (
    cache_key   text PRIMARY KEY,
    status      text NOT NULL,
    result      jsonb NOT NULL,
    cost_usd    numeric(10,5) NOT NULL,   -- what the original lookup cost: every hit saves this much
    hits        int NOT NULL DEFAULT 0,
    created_at  timestamptz NOT NULL DEFAULT now(),
    expires_at  timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS cache_expires_idx ON enrichment_cache (expires_at);

-- The cost ledger: every provider call, billed or not.
CREATE TABLE IF NOT EXISTS provider_calls (
    id               bigserial PRIMARY KEY,
    workflow_id      text,
    batch_id         text,
    lead_key         text NOT NULL,
    provider         text NOT NULL,
    position         smallint NOT NULL,            -- 1 = first provider tried for this lead
    outcome          text NOT NULL CHECK (outcome IN ('verified','risky','invalid','miss','error')),
    matched          boolean NOT NULL,             -- provider returned an email
    verified         boolean NOT NULL,             -- ...and it verified
    http_status      int,
    attempts         smallint NOT NULL DEFAULT 1,
    usd_cost         numeric(10,5) NOT NULL DEFAULT 0,
    verify_usd_cost  numeric(10,5) NOT NULL DEFAULT 0,
    latency_ms       int,
    error            text,
    created_at       timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS calls_provider_time_idx ON provider_calls (provider, created_at);
CREATE INDEX IF NOT EXISTS calls_batch_idx ON provider_calls (batch_id);

CREATE TABLE IF NOT EXISTS dead_letter_queue (
    id              bigserial PRIMARY KEY,
    stage           text NOT NULL CHECK (stage IN ('enrich','crm')),
    lead_key        text NOT NULL,
    batch_id        text,
    workflow_id     text,                            -- the run whose leads row a successful replay overwrites
    lead            jsonb NOT NULL,
    skip_providers  text[] NOT NULL DEFAULT '{}',   -- providers that already answered cleanly: replay skips them
    error           text,
    attempts        int NOT NULL DEFAULT 1,
    status          text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','resolved','gave_up')),
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX IF NOT EXISTS dlq_one_pending ON dead_letter_queue (stage, lead_key) WHERE status = 'pending';

-- Same lead + same payload = no second CRM write.
CREATE TABLE IF NOT EXISTS crm_sync_log (
    crm           text NOT NULL,
    lead_key      text NOT NULL,
    payload_hash  text NOT NULL,
    crm_id        text,
    action        text,
    created_at    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (crm, lead_key, payload_hash)
);
