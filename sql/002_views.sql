-- Unit economics views. Point Metabase / Grafana / psql at these.

-- ROI per provider, last 30 days. usd_per_verified is the number that decides waterfall order.
CREATE OR REPLACE VIEW v_provider_roi AS
SELECT
    provider,
    count(*)                                                      AS calls,
    count(*) FILTER (WHERE matched)                               AS matches,
    count(*) FILTER (WHERE verified)                              AS verified,
    count(*) FILTER (WHERE outcome = 'error')                     AS errors,
    round(avg(matched::int)::numeric, 4)                          AS match_rate,
    round(avg(verified::int)::numeric, 4)                         AS verified_rate,
    round(sum(usd_cost + verify_usd_cost), 4)                     AS spend_usd,
    round(sum(usd_cost + verify_usd_cost)
          / NULLIF(count(*) FILTER (WHERE verified), 0), 4)       AS usd_per_verified,
    round(avg(position)::numeric, 2)                              AS avg_position,
    percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms)      AS p95_latency_ms
FROM provider_calls
WHERE created_at > now() - interval '30 days'
GROUP BY provider;

-- Daily unit economics: coverage, spend, cost per verified lead, cache savings.
CREATE OR REPLACE VIEW v_daily_unit_economics AS
SELECT
    date_trunc('day', created_at)::date                           AS day,
    count(*)                                                      AS leads,
    count(*) FILTER (WHERE status = 'verified')                   AS verified,
    round(avg((status = 'verified')::int)::numeric, 4)            AS verified_coverage,
    round(avg((status IN ('verified','risky'))::int)::numeric, 4) AS any_email_coverage,
    round(sum(cost_usd), 4)                                       AS spend_usd,
    round(sum(cost_usd) / NULLIF(count(*) FILTER (WHERE status = 'verified'), 0), 4) AS usd_per_verified_lead,
    count(*) FILTER (WHERE cache_hit)                             AS cache_hits,
    round(sum(avoided_cost_usd), 4)                               AS cache_savings_usd,
    percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms)      AS p95_latency_ms
FROM leads
GROUP BY 1;

CREATE OR REPLACE VIEW v_batch_summary AS
SELECT
    b.id AS batch_id, b.source, b.created_at, b.total_rows, b.unique_leads, b.duplicates, b.invalid_rows,
    count(l.*)                                                    AS done,
    count(l.*) FILTER (WHERE l.status = 'verified')               AS verified,
    count(l.*) FILTER (WHERE l.status = 'risky')                  AS risky,
    count(l.*) FILTER (WHERE l.status = 'not_found')              AS not_found,
    count(l.*) FILTER (WHERE l.status = 'failed')                 AS failed,
    count(l.*) FILTER (WHERE l.cache_hit)                         AS cache_hits,
    round(coalesce(sum(l.cost_usd), 0), 4)                        AS spend_usd,
    round(coalesce(sum(l.avoided_cost_usd), 0), 4)                AS cache_savings_usd,
    round(sum(l.cost_usd) / NULLIF(count(l.*) FILTER (WHERE l.status = 'verified'), 0), 4) AS usd_per_verified_lead,
    percentile_cont(0.5)  WITHIN GROUP (ORDER BY l.latency_ms)    AS p50_latency_ms,
    percentile_cont(0.95) WITHIN GROUP (ORDER BY l.latency_ms)    AS p95_latency_ms,
    extract(epoch FROM max(l.created_at) - b.created_at)          AS wall_seconds
FROM batches b
LEFT JOIN leads l ON l.batch_id = b.id
GROUP BY b.id;
