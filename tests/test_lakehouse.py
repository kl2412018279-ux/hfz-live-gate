"""Tests for the lakehouse pipeline. Uses Parquet so no Delta jars are needed (fast, works in CI)."""
import json
import os
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "lakehouse"))
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

from pyspark.sql import SparkSession  # noqa: E402

from hfz_lakehouse import Lake, run_pipeline, validate  # noqa: E402


def good_event(i, gate="G1", queue=5, t="2026-12-20T10:00:00+00:00"):
    return {"event_id": f"e{i}", "event_time": t, "gate_id": gate, "gate_name": "Main Gate",
            "lat": 2.93, "lon": 101.29, "direction": "IN", "truck_plate": "HFZ 1000",
            "company": "Selat Freight", "cargo_type": "Furniture", "container_id": "HFZU1234567",
            "queue_length": queue, "wait_minutes": 10.0, "status": "Normal"}


@pytest.fixture(scope="session")
def spark():
    s = (SparkSession.builder.master("local[1]").appName("hfz-tests")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "2")
         .config("spark.ui.enabled", "false").getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


def write_landing(root, name, events):
    folder = root / "Files" / "landing"
    folder.mkdir(parents=True, exist_ok=True)
    with open(folder / name, "w") as f:
        for e in events:
            f.write(json.dumps(e) + "\n")


def lake_at(spark, tmp_path):
    return Lake(spark, tmp_path.resolve().as_uri(), "parquet")


def test_validate_flags_each_bad_row(spark):
    rows = [good_event(1)]
    bad = {"missing_gate_id": dict(good_event(2), gate_id=None),
           "unknown_gate": dict(good_event(3), gate_id="G9"),
           "bad_queue_length": dict(good_event(4), queue_length="abc"),
           "bad_wait_minutes": dict(good_event(5), wait_minutes=-5),
           "bad_event_time": dict(good_event(6), event_time="not-a-date")}
    rows += list(bad.values())
    as_text = [{k: (None if v is None else str(v)) for k, v in r.items()} for r in rows]
    df = spark.createDataFrame(as_text).selectExpr("*", "current_timestamp() AS _ingested_at")
    got = {r["event_id"]: r["dq_reason"] for r in validate(df).collect()}
    assert got["e1"] is None
    for reason, ev in bad.items():
        assert got[ev["event_id"]] == reason


def test_pipeline_end_to_end(spark, tmp_path):
    events = [good_event(i, gate=f"G{i % 4 + 1}") for i in range(20)]
    events.append(good_event(0))                        # duplicate of e0
    events.append(dict(good_event(99), gate_id="G9"))   # bad -> quarantine
    write_landing(tmp_path, "batch1.jsonl", events)
    lake = lake_at(spark, tmp_path)

    out = run_pipeline(lake, freshness_hours=None)
    assert out["bronze"] == 22
    assert out["silver"] == {"good": 20, "bad": 1, "dupes": 1}
    assert lake.read("fact_gate_event").count() == 20
    assert lake.read("dim_gate").count() == 4
    assert lake.read("quarantine_gate_events").first()["dq_reason"] == "unknown_gate"
    assert all(r["passed"] for r in out["dq"])


def test_rerun_is_idempotent_and_incremental(spark, tmp_path):
    write_landing(tmp_path, "batch1.jsonl", [good_event(i) for i in range(5)])
    lake = lake_at(spark, tmp_path)
    run_pipeline(lake, freshness_hours=None)

    again = run_pipeline(lake, freshness_hours=None)    # same files -> nothing new
    assert again["bronze"] == 0
    assert lake.read("silver_gate_events").count() == 5

    # new file: 2 new events + 1 event_id that silver already has
    write_landing(tmp_path, "batch2.jsonl", [good_event(10), good_event(11), good_event(1)])
    third = run_pipeline(lake, freshness_hours=None)
    assert third["bronze"] == 3
    assert third["silver"]["good"] == 2
    assert lake.read("silver_gate_events").count() == 7
    assert lake.read("fact_gate_event").count() == 7


def test_hourly_aggregate(spark, tmp_path):
    ev = [good_event(1, gate="G2", queue=25, t="2026-12-20T10:05:00+00:00"),
          good_event(2, gate="G2", queue=5, t="2026-12-20T10:40:00+00:00"),
          good_event(3, gate="G2", queue=5, t="2026-12-20T11:10:00+00:00")]
    write_landing(tmp_path, "b.jsonl", ev)
    lake = lake_at(spark, tmp_path)
    run_pipeline(lake, freshness_hours=None)
    rows = {r["hour"]: r for r in lake.read("agg_gate_hourly").collect()}
    assert rows[10]["trucks"] == 2 and rows[10]["max_queue"] == 25 and rows[10]["congested_events"] == 1
    assert rows[11]["trucks"] == 1
