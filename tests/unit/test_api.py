from __future__ import annotations

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("httpx")
from fastapi.testclient import TestClient  # noqa: E402

from recon.breaks.api import create_app  # noqa: E402
from tests.unit.test_break_manager import bm, raised  # noqa: E402,F401


@pytest.fixture
def client(bm):  # noqa: F811
    bm.apply(raised(acct="ACC001"))
    return TestClient(create_app(bm))


def test_viewer_sees_masked_accounts(client):
    rows = client.get("/breaks").json()
    assert rows[0]["canonical_account_id"] == "AC**01"
    assert client.get("/breaks", headers={"X-Role": "ops"}).json()[0]["canonical_account_id"] == "ACC001"


def test_viewer_cannot_mutate(client):
    r = client.post("/breaks/b1/assign", json={"assignee": "a", "event_ts": 1})
    assert r.status_code == 403


def test_four_eyes_over_http(client):
    ops = {"X-Role": "ops", "X-User": "alice"}
    rid = client.post("/breaks/b1/resolution-requests", json={"reason": "x"}, headers=ops).json()["request_id"]
    assert client.post(f"/approvals/{rid}/approve", json={"event_ts": 5}, headers=ops).status_code == 403
    r = client.post(f"/approvals/{rid}/approve", json={"event_ts": 5}, headers={"X-Role": "ops", "X-User": "bob"})
    assert r.status_code == 200
    assert client.get("/breaks/b1").json()["state"] == "RESOLVED"
    assert [a["to_state"] for a in client.get("/breaks/b1/audit").json()][-1] == "RESOLVED"


def test_illegal_transition_is_409(client):
    client.post("/breaks/b1/assign", json={"assignee": "a", "event_ts": 1}, headers={"X-Role": "ops"})
    r = client.post("/breaks/b1/assign", json={"assignee": "a", "event_ts": 2}, headers={"X-Role": "ops"})
    assert r.status_code == 409


def test_export_csv(client):
    r = client.get("/export/audit.csv", headers={"X-Role": "admin"})
    assert r.status_code == 200 and r.text.startswith("audit_id,")
