"""FastAPI integration tests for structflow-triage."""

from fastapi.testclient import TestClient

from structflow_triage.api import create_app
from structflow_triage.config import Settings
from structflow_triage.providers import HeuristicProvider
from structflow_triage.storage import TriageStore


def test_api_triage_batch_stats_and_dlq_endpoints() -> None:
    store = TriageStore(":memory:")
    app = create_app(
        settings=Settings(rate_limit_rps=500.0),
        store=store,
        provider=HeuristicProvider(),
    )
    client = TestClient(app)

    assert client.get("/health").status_code == 200

    batch = client.post(
        "/triage/batch",
        json={
            "run_label": "api-test",
            "incidents": [
                {
                    "incident_id": "A-1",
                    "title": "PostgreSQL pool exhausted",
                    "body": "Checkout returned HTTP 503 PoolTimeoutError during peak traffic.",
                },
                {
                    "incident_id": "A-2",
                    "title": "PostgreSQL pool exhausted",
                    "body": "Checkout returned HTTP 503 PoolTimeoutError during peak traffic.",
                },
                {
                    "incident_id": "A-3",
                    "title": "Weird blip",
                    "body": "Maybe something intermittent.",
                },
            ],
        },
    )
    assert batch.status_code == 200
    summary = batch.json()["summary"]
    assert summary["succeeded"] == 2
    assert summary["skipped_duplicate"] == 1
    assert summary["needs_review"] == 1

    review_records = client.get("/records?needs_review=true")
    assert review_records.status_code == 200
    assert len(review_records.json()) == 1

    stats = client.get("/stats")
    assert stats.status_code == 200
    assert stats.json()["records_stored"] == 2

    dlq = client.get("/dlq")
    assert dlq.status_code == 200
    assert dlq.json() == []

    too_many = [
        {"incident_id": f"X-{i}", "title": "Ping", "body": "Body text."} for i in range(101)
    ]
    assert client.post("/triage/batch", json={"incidents": too_many}).status_code == 422
    assert (
        client.post(
            "/triage",
            json={"incident_id": "BIG", "title": "Too big", "body": "b" * 20_001},
        ).status_code
        == 422
    )

    store.close()
