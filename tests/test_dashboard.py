from fastapi.testclient import TestClient

from modpipe.dashboard import app as dash


def test_index_and_health():
    c = TestClient(dash.app)
    assert c.get("/healthz").json() == {"ok": True}
    r = c.get("/")
    assert r.status_code == 200 and "Moderation Dashboard" in r.text


def test_review_rejects_bad_outcome():
    c = TestClient(dash.app)
    assert c.post("/api/review/abc", json={"outcome": "maybe"}).status_code == 422
