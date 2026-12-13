-- OLTP system of record: reference data, configs, checkpoints, break workflow, four-eyes, audit.
-- Mirrors recon.db.SQLITE_SCHEMA (used by tests) with Postgres types, enums and immutability triggers.

CREATE TYPE break_state AS ENUM ('DETECTED','PENDING_GRACE','OPEN','ASSIGNED','INVESTIGATING','RESOLVED','CLOSED','REOPENED');
CREATE TYPE run_mode AS ENUM ('LIVE','SHADOW','REPLAY');

-- ---------------------------------------------------------------- reference data (effective-dated)
CREATE TABLE refdata_security (
  figi text PRIMARY KEY, ticker text NOT NULL, cusip text, isin text, updated_at timestamptz NOT NULL DEFAULT now());

CREATE TABLE refdata_symbology (
  source_symbol text NOT NULL, id_type text NOT NULL CHECK (id_type IN ('TICKER','CUSIP','ISIN','FIGI')),
  effective_from_trade_date date NOT NULL, effective_to_trade_date date,
  figi text NOT NULL REFERENCES refdata_security(figi),
  PRIMARY KEY (source_symbol, id_type, effective_from_trade_date),
  CHECK (effective_to_trade_date IS NULL OR effective_to_trade_date >= effective_from_trade_date));
-- No two overlapping spans for the same identifier (K-13).
CREATE EXTENSION IF NOT EXISTS btree_gist;
ALTER TABLE refdata_symbology ADD CONSTRAINT symbology_no_overlap EXCLUDE USING gist (
  source_symbol WITH =, id_type WITH =,
  daterange(effective_from_trade_date, coalesce(effective_to_trade_date, 'infinity'::date), '[]') WITH &&);

CREATE TABLE refdata_account (
  canonical_account_id text PRIMARY KEY, name text, parent_account_id text REFERENCES refdata_account(canonical_account_id),
  owner text);
CREATE TABLE refdata_account_xref (
  source_id text NOT NULL, source_account text NOT NULL, effective_from date NOT NULL, effective_to date,
  canonical_account_id text NOT NULL REFERENCES refdata_account(canonical_account_id),
  PRIMARY KEY (source_id, source_account, effective_from));

CREATE TABLE refdata_calendar (
  version text PRIMARY KEY, valid_from date NOT NULL, valid_to date NOT NULL, body jsonb NOT NULL,
  loaded_at timestamptz NOT NULL DEFAULT now());

-- ---------------------------------------------------------------- versioned config
CREATE TABLE config_version (
  kind text NOT NULL, version text NOT NULL, body text NOT NULL, approved_by text, created_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (kind, version));

-- ---------------------------------------------------------------- ingestion checkpoints
CREATE TABLE adapter_checkpoint (
  source_id text NOT NULL, ckpt_key text NOT NULL, ckpt_value text NOT NULL, updated_seq bigint NOT NULL DEFAULT 0,
  updated_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (source_id, ckpt_key));
CREATE TABLE processed_file (
  source_id text NOT NULL, sha256 char(64) NOT NULL, file_name text NOT NULL, raw_ref text NOT NULL,
  record_count integer NOT NULL, processed_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (source_id, sha256));
CREATE TABLE processed_event (consumer text NOT NULL, idem_key text NOT NULL, PRIMARY KEY (consumer, idem_key));

-- ---------------------------------------------------------------- break workflow
CREATE TABLE break_incident (
  incident_id text PRIMARY KEY, root_cause text NOT NULL, figi text, canonical_account_id text, trade_date date,
  qty numeric(18,8), state text NOT NULL, created_event_ts bigint NOT NULL);

CREATE TABLE break_case (
  break_id text PRIMARY KEY, run_id text NOT NULL, mode run_mode NOT NULL CHECK (mode = 'LIVE'),
  break_type text NOT NULL, pair_id text, state break_state NOT NULL, severity text NOT NULL,
  figi text, canonical_account_id text, trade_date date, notional numeric(28,8),
  detected_event_ts bigint NOT NULL, resolved_event_ts bigint, resolution text, assignee text,
  incident_id text, payload jsonb NOT NULL, version integer NOT NULL DEFAULT 1);
CREATE INDEX ix_break_corr ON break_case (figi, canonical_account_id, trade_date);
CREATE INDEX ix_break_open ON break_case (state) WHERE state NOT IN ('RESOLVED','CLOSED');

CREATE TABLE break_audit (
  audit_id bigserial PRIMARY KEY, break_id text NOT NULL REFERENCES break_case(break_id),
  from_state break_state, to_state break_state NOT NULL, actor text NOT NULL, reason text,
  event_ts bigint NOT NULL, source_event_id text, recorded_at timestamptz NOT NULL DEFAULT now(),
  UNIQUE (break_id, to_state, source_event_id));

-- Immutable audit trail: append-only.
CREATE FUNCTION forbid_mutation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION '% is append-only', TG_TABLE_NAME; END $$;
CREATE TRIGGER break_audit_immutable BEFORE UPDATE OR DELETE ON break_audit
  FOR EACH ROW EXECUTE FUNCTION forbid_mutation();

CREATE TABLE approval_request (
  request_id text PRIMARY KEY, kind text NOT NULL CHECK (kind IN ('MANUAL_RESOLVE','RULE_CHANGE')),
  target_id text NOT NULL, payload jsonb NOT NULL, requested_by text NOT NULL, approved_by text,
  state text NOT NULL CHECK (state IN ('PENDING','APPROVED','REJECTED')),
  created_at timestamptz NOT NULL DEFAULT now(),
  CHECK (approved_by IS NULL OR approved_by <> requested_by));   -- four-eyes, enforced by the database too

CREATE TABLE timing_carry (
  run_id text NOT NULL, snapshot_source text NOT NULL, exec_key text NOT NULL, first_cycle text NOT NULL,
  payload jsonb NOT NULL, PRIMARY KEY (run_id, snapshot_source, exec_key));
