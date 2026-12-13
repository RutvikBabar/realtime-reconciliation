"""Break REST API (FastAPI) over the Postgres workflow store.

Role-based masking: callers send ``X-Role`` (viewer | ops | admin) and ``X-User``. Viewers see
masked account identifiers; only ops/admin may change state; four-eyes is enforced by the manager.
In production put this behind the org's SSO proxy, which sets those headers (never trust them from
the open internet).
"""

from __future__ import annotations

import json
from typing import Any

from fastapi import FastAPI, Header, HTTPException, Response
from pydantic import BaseModel

from recon.breaks.manager import ACTIVE, BreakManager, FourEyesError, TransitionError

ROLES = {"viewer", "ops", "admin"}


def mask(acct: str | None) -> str | None:
    if not acct:
        return acct
    return acct[:2] + "*" * max(0, len(acct) - 4) + acct[-2:]


class Assign(BaseModel):
    assignee: str
    event_ts: int


class ResolveRequest(BaseModel):
    reason: str


class Approve(BaseModel):
    event_ts: int


def create_app(bm: BreakManager, now_event_ts=lambda: 0) -> FastAPI:  # noqa: ANN001
    app = FastAPI(title="Recon Break API", version="1.0",
                  description="Operational reconciliation control - not a source of settlement finality.")

    def role_of(x_role: str | None) -> str:
        role = (x_role or "viewer").lower()
        if role not in ROLES:
            raise HTTPException(403, f"unknown role {role}")
        return role

    def require_ops(role: str) -> None:
        if role not in ("ops", "admin"):
            raise HTTPException(403, "ops or admin role required")

    def render(row: dict[str, Any], role: str) -> dict[str, Any]:
        out = {k: v for k, v in row.items() if k != "payload"}
        out["details"] = json.loads(row["payload"]).get("details") if row.get("payload") else None
        if role == "viewer":
            out["canonical_account_id"] = mask(out.get("canonical_account_id"))
        return out

    @app.get("/breaks")
    def list_breaks(state: str | None = None, break_type: str | None = None, severity: str | None = None,
                    open_only: bool = True, limit: int = 200, x_role: str | None = Header(None)) -> list[dict[str, Any]]:
        role = role_of(x_role)
        sql = "SELECT * FROM break_case WHERE 1=1"
        params: list[Any] = []
        if open_only and not state:
            sql += f" AND state IN ({','.join('?' * len(ACTIVE))})"
            params += ACTIVE
        for col, val in (("state", state), ("break_type", break_type), ("severity", severity)):
            if val:
                sql += f" AND {col}=?"
                params.append(val)
        sql += " ORDER BY detected_event_ts, break_id LIMIT ?"
        params.append(min(limit, 5000))
        return [render(r, role) for r in bm.db.query(sql, params)]

    @app.get("/breaks/{break_id}")
    def get_break(break_id: str, x_role: str | None = Header(None)) -> dict[str, Any]:
        row = bm.db.one("SELECT * FROM break_case WHERE break_id=?", (break_id,))
        if row is None:
            raise HTTPException(404, break_id)
        return render(row, role_of(x_role))

    @app.get("/breaks/{break_id}/audit")
    def audit(break_id: str, x_role: str | None = Header(None)) -> list[dict[str, Any]]:
        role_of(x_role)
        return bm.db.query("SELECT * FROM break_audit WHERE break_id=? ORDER BY audit_id", (break_id,))

    def _guard(fn, *a):  # noqa: ANN001, ANN202
        try:
            return fn(*a)
        except TransitionError as exc:
            raise HTTPException(409, str(exc)) from exc
        except FourEyesError as exc:
            raise HTTPException(403, str(exc)) from exc
        except KeyError as exc:
            raise HTTPException(404, str(exc)) from exc

    @app.post("/breaks/{break_id}/assign")
    def assign(break_id: str, body: Assign, x_role: str | None = Header(None)) -> dict[str, str]:
        require_ops(role_of(x_role))
        _guard(bm.assign, break_id, body.assignee, body.event_ts)
        return {"status": "ASSIGNED"}

    @app.post("/breaks/{break_id}/resolution-requests")
    def request_resolution(break_id: str, body: ResolveRequest, x_role: str | None = Header(None),
                           x_user: str = Header(...)) -> dict[str, str]:
        require_ops(role_of(x_role))
        return {"request_id": bm.request_manual_resolution(break_id, x_user, body.reason)}

    @app.post("/approvals/{request_id}/approve")
    def approve(request_id: str, body: Approve, x_role: str | None = Header(None),
                x_user: str = Header(...)) -> dict[str, str]:
        require_ops(role_of(x_role))
        _guard(bm.approve, request_id, x_user, body.event_ts)
        return {"status": "APPROVED"}

    @app.get("/incidents")
    def incidents(x_role: str | None = Header(None)) -> list[dict[str, Any]]:
        role = role_of(x_role)
        rows = bm.db.query("SELECT i.*, (SELECT count(*) FROM break_case b WHERE b.incident_id=i.incident_id) AS n_breaks "
                           "FROM break_incident i ORDER BY created_event_ts")
        if role == "viewer":
            for r in rows:
                r["canonical_account_id"] = mask(r.get("canonical_account_id"))
        return rows

    @app.get("/summary")
    def summary(x_role: str | None = Header(None)) -> dict[str, Any]:
        role_of(x_role)
        return bm.summary(now_event_ts())

    @app.get("/export/audit.csv")
    def export_audit(x_role: str | None = Header(None)) -> Response:
        require_ops(role_of(x_role))
        return Response(bm.export_audit_csv(), media_type="text/csv")

    return app
