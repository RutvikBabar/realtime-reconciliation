-- Append-only analytical history. Writers micro-batch (1 s / 5k rows); readers dedupe with argMax.
CREATE DATABASE IF NOT EXISTS recon;

CREATE TABLE IF NOT EXISTS recon.canonical_execution (
  run_id String, mode LowCardinality(String), source_id LowCardinality(String), exec_id String,
  record_version UInt64, action LowCardinality(String), event_id String,
  figi LowCardinality(String), canonical_account_id String, side LowCardinality(String),
  qty Decimal(18, 8), price Decimal(18, 8), exec_ts_utc Int64,
  derived_trade_date Date, derived_settle_date Nullable(Date), session LowCardinality(String),
  venue LowCardinality(String), date_flags Array(String), alt_ids Map(String, String),
  raw_ref String, ingest_ts_utc Int64, mapping_version String, date_rule_version String
) ENGINE = MergeTree
PARTITION BY toYYYYMM(derived_trade_date)
ORDER BY (run_id, figi, derived_trade_date, exec_ts_utc, source_id, exec_id, record_version);

-- Never rely on background merges for exactly-once reads: dedupe at query time (plan §9.2).
CREATE VIEW IF NOT EXISTS recon.v_canonical_execution_latest AS
SELECT run_id, source_id, exec_id,
       argMax(record_version, record_version) AS record_version,
       argMax(action, record_version) AS action, argMax(event_id, record_version) AS event_id,
       argMax(figi, record_version) AS figi, argMax(canonical_account_id, record_version) AS canonical_account_id,
       argMax(side, record_version) AS side, argMax(qty, record_version) AS qty, argMax(price, record_version) AS price,
       argMax(exec_ts_utc, record_version) AS exec_ts_utc,
       argMax(derived_trade_date, record_version) AS derived_trade_date,
       argMax(derived_settle_date, record_version) AS derived_settle_date
FROM recon.canonical_execution
GROUP BY run_id, source_id, exec_id
HAVING action NOT IN ('CANCEL', 'BUST');

-- Bi-temporal snapshot population for cycle cutoff {cutoff:Int64} on trade date {td:Date}:
--   SELECT * FROM recon.v_canonical_execution_latest
--   WHERE run_id = {run:String} AND source_id = {src:String}
--     AND derived_trade_date = {td:Date} AND exec_ts_utc <= {cutoff:Int64}

CREATE TABLE IF NOT EXISTS recon.raw_index (
  run_id String, source_id LowCardinality(String), exec_id String, record_version UInt64, raw_ref String,
  exec_ts_utc Int64
) ENGINE = MergeTree ORDER BY (run_id, source_id, exec_id);

CREATE TABLE IF NOT EXISTS recon.match_result (
  run_id String, pair_id LowCardinality(String), match_id String, status LowCardinality(String),
  pass_used LowCardinality(String), diffs Array(String), event_ts Int64, legs Array(Array(String)),
  rule_version String, reason String DEFAULT ''
) ENGINE = MergeTree ORDER BY (run_id, pair_id, event_ts, match_id);

CREATE TABLE IF NOT EXISTS recon.break_event (
  run_id String, mode LowCardinality(String), kind LowCardinality(String), break_id String,
  break_type LowCardinality(String), scope LowCardinality(String), event_ts Int64,
  resolution LowCardinality(Nullable(String)), figi Nullable(String), legs Array(Array(String))
) ENGINE = MergeTree ORDER BY (run_id, break_id, event_ts);

CREATE TABLE IF NOT EXISTS recon.snapshot_diff (
  run_id String, pair_id String, cycle String, trade_date Date, cutoff_ts_utc Int64,
  matched UInt64, attribute_diffs UInt64, timing_difference UInt64, timing_resolved UInt64,
  missing_external UInt64, missing_internal UInt64, stream_drift UInt64, accounted UInt64, unaccounted UInt64,
  stream_totals String, file_totals String
) ENGINE = MergeTree ORDER BY (run_id, pair_id, cutoff_ts_utc);

CREATE TABLE IF NOT EXISTS recon.source_health (
  ts Int64, source_id LowCardinality(String), events UInt64, dlq UInt64, ingest_lag_ns Int64, watermark Int64
) ENGINE = MergeTree ORDER BY (source_id, ts);

CREATE TABLE IF NOT EXISTS recon.metrics_recon (
  ts Int64, name LowCardinality(String), labels Map(String, String), value Float64
) ENGINE = MergeTree ORDER BY (name, ts);
