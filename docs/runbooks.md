# Runbooks

All times are ET unless stated. "Event time" means source timestamps and watermarks, never wall clock.

## Source silence / outage
1. Check `recon_source_watermark_seconds{source=...}` and the `ReconWatermarkStall` alert.
2. The pair watermark is a `min()`, so **no MISSING_* breaks fire** for pairs involving a silent source.
   Silence holds breaks back; it does not produce false ones. A file source past its SLA window raises
   `SOURCE_LATE` instead, and MISSING_* children for its pairs are suppressed (linked to `sla:<id>`).
3. Once the source resumes, its heartbeat advances the watermark; held items expire or match normally,
   and `SOURCE_LATE` resolves with `SOURCE_ARRIVED`.

## Corrupt or truncated file
1. The adapter compares the file to its `.done` marker (`record_count`, `total_qty`). On mismatch the
   whole file is quarantined: nothing emitted, `dlq.adapter` gets `QUARANTINED ...`.
2. Ask the sender for a re-drop. A corrected file has a new SHA-256 and is processed. An identical re-drop
   is ignored.

## Replay an archived day (no alerts, no OLTP writes)
```
recon replay --archive var/demo/archive --workdir var/replay --run-id replay-2026-12-16
```
`mode=REPLAY` events never touch Postgres workflow state or alerting (`break_case` has `CHECK (mode='LIVE')`).
Compare `normalized_digest` with the LIVE run to prove determinism.

## Unexpected schema change
Header-based CSV parsing tolerates reordered and extra columns. A missing required field, an unknown enum
value or an unknown message type routes the record to `dlq.adapter` with the reason. Update
`mappings/<source>.yaml`, add a fixture, then run `python tools/regen_golden.py` and review the diff.

## Mass-break suppression
Prefer fixing the cause: source late, calendar or refdata. A bad tolerance or mapping goes through a
`RULE_CHANGE` approval (four-eyes) and a replay of the day under the new rule version. Do not bulk-close.
Manual resolution always needs a second approver.

## Holiday / DST calendar update
Edit `config/calendar/us_equities.yaml`: holidays, early closes, settlement-only holidays,
`overnight_closed`, and extend `valid_to`. Outside its validity window the pipeline raises
`CalendarExpiredError` rather than guessing. Run `pytest tests/unit/test_dates.py`. DST needs no action:
all conversion is UTC -> America/New_York via zoneinfo inside `recon.dates`.

## Matcher state restore
Each partition checkpoint holds canonical state **plus the consumed offset**.
`Matcher(..., store=<RocksStateStore|FileStateStore>)` restores and resumes from that offset. Outputs emitted
after the checkpoint are re-emitted, and the Break Manager applies them idempotently.
`test_matcher_kill_and_restore_mid_day` exercises exactly this.
