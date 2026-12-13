# Real-time reconciliation for 23/5 US equities

A plug-and-play post-trade reconciliation pipeline for the 23-hour, 5-day session (Nasdaq, NYSE Arca,
Cboe EDGX, MEMX, 24X) and NSCC UTC 24x5 clearing. It continuously matches internal books against broker,
clearing and prime-broker views. Matching is event-time and deterministic: an archived day replays to
byte-identical matches and breaks.

> Operational reconciliation control only. Not on the order path, not a clearing agency, not a
> source of settlement finality.

## What makes it non-trivial

* **23/5 trade dates.** 21:00-23:59 ET trades for the *next* business day. The 20:00-21:00 pause,
  weekends and holidays are derived from the calendar. Symbology resolves on the derived trade date, so a
  ticker rename takes effect at the 21:00 rollover. T+1 counts settlement days (a Columbus Day trade
  settles Tuesday). See `recon/dates`.
* **Event-time determinism.** No wall clock anywhere in matching. Per-source watermarks travel *in-band*:
  the enricher broadcasts WATERMARK markers into every `figi` partition, so each matcher partition is a
  pure function of its own log. Archive replay is byte-identical, and kill/restore resumes identically.
* **Bi-temporal real-time-to-file recon.** Intraday clearing cycles are diffed against the stream as of each
  cutoff (three buckets, symmetric near-cutoff TIMING_DIFFERENCE). Every snapshot discrepancy must be
  *accounted for* by an open streaming break, or it becomes `STREAM_DRIFT`.
* **Bounded many-to-many.** Average-price allocations and fractional retail fills aggregate inside an
  explicit group key. There is no subset-sum search.
* **Amend/cancel/bust cascades.** `MATCH_SUPERSEDED` re-hydrates surviving legs with a refreshed grace window.

Design decisions that depart from the original plan, with reasons, are in
[docs/architecture.md](docs/architecture.md).

## Quick start

```bash
python -m venv .venv && . .venv/bin/activate      # Windows: .venv\Scripts\activate
pip install -e ".[dev]"
pytest -m "not slow"          # unit, golden-file, property tests (~15 s)
pytest -m slow                # full-day scenario, archive replay determinism, chaos (~8 min)

recon demo                    # replay a labeled synthetic 23-hour day end to end, print precision/recall
recon replay                  # re-ingest var/demo/archive with mode=REPLAY, print normalized digest
recon api                     # Break REST API over the demo database (http://127.0.0.1:8080/docs)
python tools/bench.py         # writes docs/benchmark-report.md
```

`docker compose -f infra/docker-compose.yml up -d` brings up Redpanda, PostgreSQL, ClickHouse, MinIO
(object lock), Prometheus and Grafana with the DDL in `migrations/`. The production backends
(`KafkaBus`, `S3Archive`, `ClickHouseAnalytics`, `RocksStateStore`, psycopg) sit behind the same interfaces
as the in-memory ones the tests use. **They have not yet been run against the compose stack.**

## Results (synthetic day, see [docs/benchmark-report.md](docs/benchmark-report.md))

| Gate | Target | Measured |
|---|---|---|
| Injected-break recall | >= 99% | 100% |
| False-break rate post-grace | < 1% | 0% |
| Late arrivals auto-resolved | all | all |
| Replay determinism | 100% | normalized digest identical |
| Snapshot recon of 1M executions | < 10 min | ~6-7 s |
| Sustained throughput (core, 1 core) | >= 1,000 ev/s | ~1,280 executions/s, flat across volumes (~1,530 staging events/s incl. heartbeats) |
| Snapshot discrepancies explained by streaming loop | 100% | 100% (0 STREAM_DRIFT) |

## Layout

```
src/recon/
  dates/        pure 23/5 trade/clearing/settle date library + calendar
  adapters/     stateless adapter, transports (queue, file drop), parsers (CSV, JSON, FIX), YAML mapping engine
  enrich/       refdata (effective-dated symbology, accounts), Enricher (dates, watermarks, SLA)
  match/        PartitionMatcher (passes, aggregation, cascades, expiry), Matcher service + state stores
  snapshot/     bi-temporal reconciler, FILE_CUTOFF scheduler, TD/SD position + cash roll-forward
  breaks/       break events, Break Manager (workflow, audit, four-eyes, correlation), REST API
  synth/        deterministic 23/5 ground-truth generator with labeled faults, scorer
  pipeline.py   single-node wiring, simulation driver, archive replay driver
mappings/       per-source YAML specs + golden fixtures      config/   sources, match pairs, severities, calendar, refdata
migrations/     postgres (OLTP) + clickhouse (analytics)     infra/    docker compose, prometheus, grafana
tests/          unit, golden, property, scenario/replay/chaos  docs/    architecture, runbooks, benchmark report
```

## Adding a source

1. Write `mappings/<source_id>.yaml`. No Python is needed (`pb_json` was onboarded this way, and a test
   enforces that no source id appears in core code).
2. Add raw samples under `mappings/fixtures/<source_id>/`, then run `python tools/regen_golden.py`.
3. Register in `config/sources.yaml` with `mode: SHADOW`, `max_out_of_order`, and SLA windows for files.
4. Add the match pair(s) in `config/match_pairs.yaml`.
5. Run a full 23-hour cycle in SHADOW (breaks go to analytics only), tune grace, then flip to `LIVE`.
