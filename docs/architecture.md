# Architecture and design decisions

This implements plan v2.0 (Phases 1-6 plus the Phase 7 benchmark/chaos work) as a single-node Python
system. This document records **where the build deliberately departs from the plan and why**. Each item
was found while implementing and is covered by a test.

## Pipeline

```
raw source (queue / file drop)
  -> Adapter (stateless): archive raw bytes + SHA-256 sidecar -> parse -> YAML map -> validate
  -> staging.execution            key = source_id            (HEARTBEATs in-band)
  -> Enricher: 23/5 dates, symbology @ derived_trade_date, accounts, venue/session, flags,
               per-source watermark -> WATERMARK marker broadcast to EVERY enriched partition, SLA
  -> enriched.execution           key = figi (8 partitions)
  -> Streaming Matcher (one PartitionMatcher per partition; pure function of its log)
  -> breaks / match.results       -> Break Manager (Postgres workflow, LIVE only) + ClickHouse
  -> control (FILE_CUTOFF)        -> Snapshot service (bi-temporal 3-bucket diff, drift accounting)
```

## Decisions that change plan v2.0

### D-1 Watermarks travel in-band, not on a `control` topic
Plan §6.1 puts HEARTBEATs on `control`. The matcher would then consume two topics, and the interleaving
of a heartbeat relative to data in a partition depends on consumer scheduling. That cannot give byte-identical replay.
**Instead:** adapters emit HEARTBEATs into `staging.execution`. The Enricher turns `max(event_time, heartbeat) - max_out_of_order`
into a WATERMARK marker and **broadcasts it into every enriched partition**. Each matcher partition is then a
pure function of its own log. `control` keeps file-cutoff and operational signals only.
Test: `test_archive_replay_is_byte_identical`, `test_watermark_markers_are_broadcast_in_band_to_every_partition`.

### D-2 `staging.execution` is keyed by `source_id`, not `source_id|exec_id`
Per-source ordering is required so a heartbeat can never overtake the data it vouches for. A single
source sustains far more than its share of 10k ev/s on one partition.

### D-3 `break_id` does not hash `run_id`
A REPLAY of a day produces the same break IDs as LIVE, so the two can be diffed directly. Isolation
comes from `mode` gating (only LIVE touches OLTP; Postgres has `CHECK (mode='LIVE')`) and `run_id` columns.

### D-4 DST does not happen mid-session (K-03 premise corrected)
US clocks change at 02:00 local on **Sunday**, when no 23/5 session runs. What changes is the UTC
instant of the Sunday 21:00 open (01:00Z under EDT, 02:00Z under EST). Hard-coding a UTC rollover would be
wrong for half the year. Tests cover both Sunday opens and the repeated 01:00 hour.

### D-5 T+n counts settlement days *after* the trade date
A trade on Columbus Day (exchange open, banks closed) settles T+1 on Tuesday, the same as Friday's trades.
Pre-rolling the trade date to a settlement day first (an easy bug) gives Wednesday. Only T+0 rolls forward.

### D-6 Session validity is derived from the calendar
"The session starting at 21:00 on day X is valid iff X+1 is a trading day" makes holidays fall out
correctly. The Sunday night before MLK day is not a session; Monday night on MLK day trades for Tuesday.
The Thursday night before Good Friday is not a session.

### D-7 Pause-window prints get a provisional trade date and a SESSION_ANOMALY break
"Never silently assign" a trade date was taken literally: a DLQ would drop a real execution from matching.
Instead the print gets a provisional trade date flagged `PAUSE_PROVISIONAL_TD`, still reconciles, and always
raises `SESSION_ANOMALY`. Venues in `pause_late_print_venues` get the same-day date without the flag.

### D-8 Attribute mismatches also wait for grace
An id-match with a qty/price/side difference is held as a pending match. It is raised only when the
pair watermark passes `max(leg exec_ts) + grace`, so an in-flight broker correction (FIX 150=G) fixes it
without a page. A late correction auto-resolves the raised break.

### D-9 A figi-changing AMEND retracts from the old partition
Partitioning by figi means an amend that changes the symbol lands in a different partition from its
original. The Enricher remembers `(source, exec_id) -> figi` and emits a synthetic CANCEL into the old
partition. There the original's counterparty is re-hydrated instead of staying matched to a ghost.
The matcher treats an AMEND for an unknown exec as an insert.

### D-10 Snapshot recon is the completeness check of the streaming loop
Every MISSING_* the snapshot finds must already be an open streaming break on the same leg
("accounted"). An unaccounted discrepancy is raised as `STREAM_DRIFT`. Two details make that precise:
* **Symmetric near-cutoff rule:** items only on *either* side with `exec_ts in [C - grace, C]` are
  TIMING_DIFFERENCE (neither the file cycle nor the streaming grace has settled), re-checked at N+1.
* **Pause-window final cycle:** the last file declares `complete_through_ts_utc` = 21:00 (no session
  trades 20:00-21:00). The final snapshot waits until the stream watermark is strictly past `C + grace`.
  Without this, fills in the last 15 minutes of the day would never be raised.

### D-11 Item identity for FIX corrections is the original fill
For 150=G/H the canonical `exec_id` is ExecRefID(19); the correction's own ExecID goes to
`alt_ids.correction_exec_id`. `record_version` = MsgSeqNum(34): monotonic within a session and identical
on PossDup resends, so resends dedupe and corrections outrank originals (assumption A-02 below).

### D-12 Correlation rules are configuration
`config/correlation.yaml` (root causes such as `BROKER_DID_NOT_REPORT`, `CLEARING_SUBMISSION_GAP`,
`BROKER_DATA_ERROR`). Correlation uses a shared leg first, then `(figi, trade_date, qty, root account)`.
Omnibus sleeves resolve to their parent through reference data. A test enforces that no
source id is hard-coded outside the synthetic generator.

## Determinism guarantees (and their boundary)

* Matcher partitions: a pure function of their log; snapshots are canonical JSON. Kill/restore resumes identically.
* Archive replay: adapters re-ingest archived batches in recorded `ingest_seq` order. Event IDs derive from
  `raw_ref`, so the staging log, the enriched logs and every match/break are identical (`normalized_digest`).
* **Boundary:** with several concurrently running enricher consumers in production, cross-source staging
  order is decided by real arrival. There, replay from the **enriched log** (always byte-identical) or keep
  the enricher single-consumer (one staging partition is enough at the plan's volumes).

## Known limitations (honest list)

* **Backends not exercised here.** Docker was not running on the build machine. `KafkaBus`, `S3Archive`,
  `ClickHouseAnalytics`, `RocksStateStore` and Postgres-via-psycopg are written against their client
  APIs but only the in-memory/SQLite/local-disk implementations are tested. Next step: `pytest -m infra`
  against `infra/docker-compose.yml`.
* `RocksStateStore` stores whole-partition snapshots, not per-key state. Fine to ~1e6 open items per
  partition; beyond that, move to per-key column families.
* STATUS events (`STATUS_MISMATCH`, busts reported by clearing) and position/cash *ingestion* adapters are
  not wired. The roll-forward invariants exist as tested pure functions (`recon.snapshot.rollforward`).
* No long-running metrics exporter process yet: `recon demo` writes Prometheus text to `var/demo/metrics.prom`.
* Core hot path is ~1,280 executions/s/core, flat across volumes (profiled: no superlinear cost; per-staging-event rates look volume-dependent only because the heartbeat count per day is fixed). Canonical JSON (de)serialization is the largest remaining cost:
  `orjson`/`msgspec` is the next step before considering Rust/C++ (plan principle 8).

## Assumptions to verify before LIVE

| ID | Assumption | Where |
|---|---|---|
| A-01 | Synthetic FIGIs/accounts only; load real refdata via `refdata_*` tables | config/refdata |
| A-02 | One FIX session per `source_id` per day (MsgSeqNum as record_version) | mappings/broker_gs_fix.yaml |
| A-03 | NSCC clearing business date == derived trade date; verify FIX 715/336 vs current DTCC UTC docs | recon/dates/rules.py |
| A-04 | Holiday/early-close/settlement calendar 2026-2027 incl. Good Friday DTC treatment | config/calendar |
| A-05 | Early-close days: extended hours end 17:00 ET | config/calendar |
| A-06 | No venue permits late prints in the 20:00-21:00 pause | config/calendar |
