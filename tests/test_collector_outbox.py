"""Recovery contracts for the collector side of the JSONL/Scala boundary."""

import json
from pathlib import Path
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scraper"))
from storage import Store


def test_sqlite_outbox_recovers_partial_append_and_keeps_event_identity(tmp_path):
    store = Store(tmp_path)
    record = {"id": "J1", "_event_id": "E1", "title": "مهندس بيانات", "description": "Python SQL"}
    store.ingest([record, record], mode="import", run_id="test")
    store.flush_events()
    committed = store.events_path.read_bytes()
    with store.events_path.open("ab") as file:
        file.write(b'{"interrupted":')
    resumed = Store(tmp_path)
    resumed.flush_events()
    assert resumed.events_path.read_bytes() == committed
    rows = [json.loads(line) for line in committed.decode().splitlines()]
    assert len(rows) == 1 and rows[0]["_event_id"] == "E1"
    assert rows[0]["title"] == "مهندس بيانات" and rows[0]["_sequence"] > 0
    assert resumed.stats()["events"] == 1


def test_new_observation_of_same_job_adds_event_and_preserves_description(tmp_path):
    store = Store(tmp_path)
    store.ingest([{"id": "J1", "_event_id": "E1", "title": "Data Engineer", "description": "Python SQL"}], mode="live", run_id="one")
    store.ingest([{"id": "J1", "_event_id": "E2", "title": "Data Engineer", "description": ""}], mode="live", run_id="two")
    store.flush_events()
    counts = store.stats()
    assert (counts["unique_jobs"], counts["events"], counts["duplicates"], counts["missing_descriptions"]) == (1, 2, 1, 0)
    with store.connection() as db:
        current = json.loads(db.execute("SELECT payload FROM jobs WHERE id='J1'").fetchone()[0])
    assert current["description"] == "Python SQL"
    assert [json.loads(line)["_event_id"] for line in store.events_path.read_text().splitlines()] == ["E1", "E2"]


def test_background_replay_controls_feed_the_sqlite_outbox(tmp_path):
    from collector import start_collector, status, stop_collector
    dataset = tmp_path / "fixture.jsonl"
    dataset.write_text(json.dumps({"id": "J1", "title": "Data Engineer", "timestamp": "2020-01-01T00:00:00Z"}) + "\n")
    store = Store(tmp_path / "collector")
    try:
        assert start_collector(store, {"mode": "replay", "replay_path": str(dataset), "replay_repeat": False, "replay_rate": 1000})
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline and status(store).get("status") not in {"completed", "error"}:
            time.sleep(.05)
        assert status(store)["status"] == "completed"
        row = json.loads(store.events_path.read_text().strip())
        assert row["id"] == "J1" and row["_ingestion_mode"] == "replay"
        assert row["_event_id"].startswith("replay:") and row["_sequence"] > 0
        assert row["source_timestamp"] == "2020-01-01T00:00:00Z"
        assert row["timestamp"] != row["source_timestamp"]
    finally:
        stop_collector(store)
        deadline = time.monotonic() + 5
        while status(store)["alive"] and time.monotonic() < deadline:
            time.sleep(.05)
