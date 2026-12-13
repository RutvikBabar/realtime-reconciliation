"""Prometheus text-exposition metrics for the pipeline (plan §10.1). No client library required;
``prometheus_client`` can serve the same text via a custom collector in production."""

from __future__ import annotations

from collections import Counter
from typing import Any

from recon.synth.score import final_open


def collect(pipe: Any) -> list[tuple[str, dict[str, str], float, str]]:
    m: list[tuple[str, dict[str, str], float, str]] = []

    def g(name: str, value: float, help_: str, **labels: str) -> None:
        m.append((name, labels, float(value), help_))

    for sid, a in pipe.adapters.items():
        h = a.health()
        g("recon_adapter_events_total", h.events_emitted, "staging events emitted", source=sid)
        g("recon_adapter_dlq_total", h.dlq_count, "records routed to dlq.adapter", source=sid)
        g("recon_adapter_quarantined_files_total", h.quarantined_files, "files quarantined", source=sid)
        g("recon_ingest_lag_max_seconds", h.max_ingest_lag_ns / 1e9, "max ingest_ts - event_time", source=sid)
        wm = pipe.enricher.watermark(sid)
        if wm is not None:
            g("recon_source_watermark_seconds", wm / 1e9, "per-source event-time watermark", source=sid)
    st = pipe.enricher.stats
    g("recon_enricher_dlq_total", st.dlq, "records routed to dlq.enricher")
    g("recon_enricher_watermark_broadcasts_total", st.watermarks, "in-band watermark markers broadcast")
    for k, v in pipe.matcher.stats().items():
        g(f"recon_matcher_{k}_total", v, f"matcher {k}")
    g("recon_matcher_open_pool_items", pipe.matcher.open_items(), "unmatched items held in matcher state")
    passes = Counter(r["pass_used"] for r in pipe.analytics.rows("match_result") if r["status"] != "SUPERSEDED")
    for p, n in passes.items():
        g("recon_matches_by_pass_total", n, "matches by pass", **{"pass": p})
    open_ = final_open(pipe.break_events())
    for (bt, mode), n in Counter((e["break_type"], e["mode"]) for e in open_.values()).items():
        g("recon_open_breaks", n, "open breaks by type", type=bt, mode=mode)
    resolved = Counter(e.get("resolution") for e in pipe.break_events() if e["kind"] == "RESOLVED")
    for res, n in resolved.items():
        g("recon_resolved_breaks_total", n, "resolved breaks by resolution", resolution=str(res))
    drift = sum(len(r.stream_drift) + r.unaccounted for r in pipe.snapshots.reports)
    g("recon_stream_drift_total", drift, "snapshot discrepancies not explained by the streaming loop")
    return m


def render_prometheus(metrics: list[tuple[str, dict[str, str], float, str]]) -> str:
    lines: list[str] = []
    seen: set[str] = set()
    for name, labels, value, help_ in metrics:
        if name not in seen:
            seen.add(name)
            lines += [f"# HELP {name} {help_}", f"# TYPE {name} gauge"]
        lab = ",".join(f'{k}="{v}"' for k, v in sorted(labels.items()))
        lines.append(f"{name}{{{lab}}} {value:g}" if lab else f"{name} {value:g}")
    return "\n".join(lines) + "\n"
