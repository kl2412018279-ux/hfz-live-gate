"""
HFZ Live Gate - Lakehouse (medallion) pipeline.  Fictional data only.

Bronze  : raw JSON-lines files  -> bronze_gate_events   (all text, + _source_file, _ingested_at, _batch_id)
Silver  : typed, validated, de-duplicated -> silver_gate_events  (bad rows -> quarantine_gate_events)
Gold    : star schema  dim_gate, dim_cargo, dim_date, fact_gate_event  + agg_gate_hourly
DQ      : checks written to dq_results; an 'error' check that fails stops the pipeline

The same code runs:
  * on your laptop   -> python lakehouse/run_local.py      (PySpark + Delta Lake, or Parquet)
  * in Microsoft Fabric -> notebook with the default lakehouse (root = "")
"""
from __future__ import annotations

import uuid
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

# ----------------------------------------------------------------------------- config
VALID_GATES = ["G1", "G2", "G3", "G4"]
VALID_STATUS = ["Normal", "Busy", "Congested"]
GATE_LANES = {"G1": 4, "G2": 3, "G3": 5, "G4": 2}          # reference data for dim_gate
MAX_QUEUE = 100
QUARANTINE_WARN_RATE = 0.10                                 # warn if >10% of a batch is bad

RAW_COLUMNS = ["event_id", "event_time", "gate_id", "gate_name", "lat", "lon", "direction",
               "truck_plate", "company", "cargo_type", "container_id", "queue_length",
               "wait_minutes", "status"]
# Bronze keeps everything as text (schema-on-read): a bad value can never break ingestion.
RAW_SCHEMA = T.StructType([T.StructField(c, T.StringType(), True) for c in RAW_COLUMNS])


class Lake:
    """Where tables live and which format they use."""

    def __init__(self, spark: SparkSession, root: str = "", fmt: str = "delta"):
        self.spark = spark
        self.root = root.rstrip("/")
        self.fmt = fmt

    def path(self, kind: str, name: str = "") -> str:
        base = f"{self.root}/{kind}" if self.root else kind     # Fabric: relative "Tables/x"
        return f"{base}/{name}" if name else base

    def table(self, name: str) -> str:
        return self.path("Tables", name)

    def exists(self, name: str) -> bool:
        try:
            self.spark.read.format(self.fmt).load(self.table(name)).limit(1).collect()
            return True
        except Exception:
            return False

    def read(self, name: str) -> DataFrame:
        return self.spark.read.format(self.fmt).load(self.table(name))

    def write(self, df: DataFrame, name: str, mode: str = "append") -> None:
        (df.write.format(self.fmt).mode(mode)
           .option("mergeSchema", "true").option("overwriteSchema", "true")
           .save(self.table(name)))


def new_run_id() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S") + "-" + uuid.uuid4().hex[:6]


def log_step(lake: Lake, run_id: str, step: str, batch_id: str | None, rows: int, note: str = "") -> None:
    row = [(run_id, step, batch_id, int(rows), note, datetime.now(timezone.utc))]
    schema = "run_id string, step string, batch_id string, rows long, note string, logged_at timestamp"
    lake.write(lake.spark.createDataFrame(row, schema), "_pipeline_log")


# ----------------------------------------------------------------------------- bronze
def ingest_bronze(lake: Lake, run_id: str) -> int:
    """Load only NEW landing files (files already in bronze are skipped -> safe to re-run)."""
    landing = lake.path("Files", "landing")
    try:
        raw = (lake.spark.read.schema(RAW_SCHEMA).json(landing)
               .withColumn("_source_file", F.col("_metadata.file_path")))
    except Exception as exc:                                   # no folder / no files yet
        print(f"[bronze] nothing to read in {landing}: {type(exc).__name__}")
        return 0
    raw = raw.withColumn("_source_file", F.regexp_extract("_source_file", r"([^/\\]+)$", 1))

    if lake.exists("bronze_gate_events"):
        done = lake.read("bronze_gate_events").select("_source_file").distinct()
        raw = raw.join(done, "_source_file", "left_anti")

    new = (raw.withColumn("_ingested_at", F.current_timestamp())
              .withColumn("_batch_id", F.lit(run_id)))
    n = new.count()
    if n:
        lake.write(new, "bronze_gate_events", "append")
    log_step(lake, run_id, "bronze", run_id, n)
    print(f"[bronze] {n} new rows")
    return n


# ----------------------------------------------------------------------------- silver
def _typed(df: DataFrame) -> DataFrame:
    return (df
            # try_* returns NULL for bad text instead of crashing the job (Spark ANSI mode)
            .withColumn("event_ts", F.expr("try_to_timestamp(event_time)"))
            .withColumn("queue_length_i", F.expr("try_cast(queue_length AS INT)"))
            .withColumn("wait_minutes_d", F.expr("try_cast(wait_minutes AS DOUBLE)"))
            .withColumn("lat_d", F.expr("try_cast(lat AS DOUBLE)"))
            .withColumn("lon_d", F.expr("try_cast(lon AS DOUBLE)")))


def validate(df: DataFrame) -> DataFrame:
    """Add a 'dq_reason' column: null = good row, otherwise the first rule it breaks."""
    t = _typed(df)
    rules = [
        (F.col("event_id").isNull(), "missing_event_id"),
        (F.col("event_ts").isNull(), "bad_event_time"),
        (F.col("gate_id").isNull(), "missing_gate_id"),
        (~F.col("gate_id").isin(VALID_GATES), "unknown_gate"),
        (F.col("queue_length_i").isNull() | (F.col("queue_length_i") < 0)
         | (F.col("queue_length_i") > MAX_QUEUE), "bad_queue_length"),
        (F.col("wait_minutes_d").isNull() | (F.col("wait_minutes_d") < 0), "bad_wait_minutes"),
        (~F.col("status").isin(VALID_STATUS), "bad_status"),
        (F.col("event_ts") > F.col("_ingested_at") + F.expr("INTERVAL 5 MINUTES"), "event_in_future"),
    ]
    reason = F.lit(None).cast("string")
    for cond, name in reversed(rules):                       # first matching rule wins
        reason = F.when(cond, F.lit(name)).otherwise(reason)
    return t.withColumn("dq_reason", reason)


def to_silver_columns(t: DataFrame) -> DataFrame:
    return t.select(
        "event_id",
        F.col("event_ts").alias("event_time"),
        "gate_id", "gate_name",
        F.col("lat_d").alias("lat"), F.col("lon_d").alias("lon"),
        "direction", "truck_plate", "company", "cargo_type", "container_id",
        F.col("queue_length_i").alias("queue_length"),
        F.col("wait_minutes_d").alias("wait_minutes"),
        "status",
        (F.col("queue_length_i") > 20).alias("is_congested"),
        F.round((F.col("_ingested_at").cast("long") - F.col("event_ts").cast("long")) / 60, 1)
         .alias("ingest_lag_minutes"),
        "_source_file", "_ingested_at", "_batch_id",
    )


def build_silver(lake: Lake, run_id: str) -> dict:
    """Process bronze batches that silver has not seen yet. Upsert on event_id (insert-only)."""
    if not lake.exists("bronze_gate_events"):
        return {"good": 0, "bad": 0, "dupes": 0}
    bronze = lake.read("bronze_gate_events")
    if lake.exists("_pipeline_log"):
        done = (lake.read("_pipeline_log").where("step = 'silver'")
                .select(F.col("batch_id").alias("_batch_id")).distinct())
        bronze = bronze.join(done, "_batch_id", "left_anti")
    batches = [r[0] for r in bronze.select("_batch_id").distinct().collect()]
    if not batches:
        print("[silver] no new bronze batches")
        return {"good": 0, "bad": 0, "dupes": 0}

    checked = validate(bronze).cache()
    bad = checked.where("dq_reason IS NOT NULL")
    good = checked.where("dq_reason IS NULL")

    # 1) duplicates inside this load: keep the first copy that arrived
    w = Window.partitionBy("event_id").orderBy("_ingested_at", "_source_file")
    good = good.withColumn("_rn", F.row_number().over(w))
    dupes_in_batch = good.where("_rn > 1").count()
    good = to_silver_columns(good.where("_rn = 1").drop("_rn"))

    n_bad = bad.count()
    if n_bad:
        lake.write(bad.select(*RAW_COLUMNS, "dq_reason", "_source_file", "_ingested_at", "_batch_id"),
                   "quarantine_gate_events", "append")

    # 2) duplicates against what silver already has -> insert only new event_ids
    n_before = lake.read("silver_gate_events").count() if lake.exists("silver_gate_events") else 0
    if lake.fmt == "delta" and lake.exists("silver_gate_events"):
        from delta.tables import DeltaTable
        (DeltaTable.forPath(lake.spark, lake.table("silver_gate_events")).alias("t")
         .merge(good.alias("s"), "t.event_id = s.event_id")
         .whenNotMatchedInsertAll()
         .execute())
    elif lake.exists("silver_gate_events"):                   # parquet fallback (tests)
        existing = lake.read("silver_gate_events")
        new_only = good.join(existing.select("event_id"), "event_id", "left_anti")
        merged = existing.unionByName(new_only).localCheckpoint(eager=True)
        lake.write(merged, "silver_gate_events", "overwrite")
    else:
        lake.write(good, "silver_gate_events", "overwrite")
    n_after = lake.read("silver_gate_events").count()
    n_good = n_after - n_before
    n_dupes = dupes_in_batch + (good.count() - n_good)
    checked.unpersist()

    for b in batches:
        log_step(lake, run_id, "silver", b, n_good, f"bad={n_bad} dupes={n_dupes}")
    print(f"[silver] +{n_good} rows, {n_bad} quarantined, {n_dupes} duplicates dropped")
    return {"good": n_good, "bad": n_bad, "dupes": n_dupes}


# ----------------------------------------------------------------------------- gold
def build_gold(lake: Lake, run_id: str) -> dict:
    """Rebuild the star schema from silver (small data -> full overwrite is simplest and safe)."""
    s = lake.read("silver_gate_events").cache()
    spark = lake.spark

    lanes = spark.createDataFrame(list(GATE_LANES.items()), "gate_id string, lanes int")
    dim_gate = (s.groupBy("gate_id").agg(F.first("gate_name").alias("gate_name"),
                                         F.first("lat").alias("lat"), F.first("lon").alias("lon"))
                 .join(lanes, "gate_id", "left")
                 .withColumn("gate_key", F.dense_rank().over(Window.orderBy("gate_id")))
                 .select("gate_key", "gate_id", "gate_name", "lat", "lon", "lanes"))

    dim_cargo = (s.select("cargo_type").distinct()
                  .withColumn("cargo_key", F.dense_rank().over(Window.orderBy("cargo_type")))
                  .select("cargo_key", "cargo_type"))

    bounds = s.agg(F.min(F.to_date("event_time")).alias("d0"), F.max(F.to_date("event_time")).alias("d1"))
    dim_date = (bounds.select(F.explode(F.sequence("d0", "d1")).alias("date"))
                .select(F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"), "date",
                        F.year("date").alias("year"), F.month("date").alias("month"),
                        F.date_format("date", "MMM").alias("month_name"),
                        F.date_format("date", "EEEE").alias("day_name"),
                        F.dayofweek("date").isin(1, 7).alias("is_weekend")))

    fact = (s.join(dim_gate.select("gate_id", "gate_key"), "gate_id")
              .join(dim_cargo, "cargo_type")
              .select("event_id",
                      F.date_format("event_time", "yyyyMMdd").cast("int").alias("date_key"),
                      F.hour("event_time").alias("hour"),
                      "event_time", "gate_key", "cargo_key", "direction",
                      "queue_length", "wait_minutes", "status", "is_congested"))

    agg = (s.groupBy(F.to_date("event_time").alias("date"), F.hour("event_time").alias("hour"), "gate_id")
             .agg(F.count("*").alias("trucks"),
                  F.sum(F.when(F.col("direction") == "IN", 1).otherwise(0)).alias("trucks_in"),
                  F.sum(F.when(F.col("direction") == "OUT", 1).otherwise(0)).alias("trucks_out"),
                  F.round(F.avg("wait_minutes"), 1).alias("avg_wait_minutes"),
                  F.max("queue_length").alias("max_queue"),
                  F.sum(F.col("is_congested").cast("int")).alias("congested_events")))

    counts = {}
    for name, df in [("dim_gate", dim_gate), ("dim_cargo", dim_cargo), ("dim_date", dim_date),
                     ("fact_gate_event", fact), ("agg_gate_hourly", agg)]:
        lake.write(df, name, "overwrite")
        counts[name] = lake.read(name).count()
    s.unpersist()
    log_step(lake, run_id, "gold", None, counts["fact_gate_event"], str(counts))
    print(f"[gold] {counts}")
    return counts


# ----------------------------------------------------------------------------- data quality
def run_dq(lake: Lake, run_id: str, freshness_hours: float | None = 24) -> list[dict]:
    s = lake.read("silver_gate_events")
    fact = lake.read("fact_gate_event")
    total = s.count()
    results = []

    def check(name, table, severity, failed, total_rows, detail=""):
        results.append({"run_id": run_id, "check_name": name, "table_name": table, "severity": severity,
                        "failed_rows": int(failed), "total_rows": int(total_rows),
                        "passed": int(failed) == 0, "detail": detail,
                        "checked_at": datetime.now(timezone.utc)})

    check("unique_event_id", "silver_gate_events", "error",
          total - s.select("event_id").distinct().count(), total)
    check("no_null_keys", "silver_gate_events", "error",
          s.where("event_id IS NULL OR gate_id IS NULL OR event_time IS NULL").count(), total)
    check("queue_in_range", "silver_gate_events", "error",
          s.where(f"queue_length < 0 OR queue_length > {MAX_QUEUE}").count(), total)
    check("fact_matches_silver", "fact_gate_event", "error", abs(fact.count() - total), total)
    check("every_gate_has_dim", "fact_gate_event", "error", fact.where("gate_key IS NULL").count(), total)

    if lake.exists("quarantine_gate_events"):
        q = lake.read("quarantine_gate_events").where(F.col("_batch_id") == run_id).count()
        b = lake.read("bronze_gate_events").where(F.col("_batch_id") == run_id).count()
        rate = q / b if b else 0.0
        check("quarantine_rate_ok", "quarantine_gate_events", "warn",
              q if rate > QUARANTINE_WARN_RATE else 0, b, f"rate={rate:.1%}")
    if freshness_hours is not None:
        # computed inside Spark so laptop/Fabric time zones can't confuse it
        age_h = s.agg(((F.unix_timestamp(F.current_timestamp())
                        - F.unix_timestamp(F.max("event_time"))) / 3600).alias("h")).first()["h"]
        age_h = 1e9 if age_h is None else age_h
        check("data_is_fresh", "silver_gate_events", "warn", 0 if age_h <= freshness_hours else 1, 1,
              f"latest event {age_h:.1f} h old")

    schema = ("run_id string, check_name string, table_name string, severity string, failed_rows long, "
              "total_rows long, passed boolean, detail string, checked_at timestamp")
    lake.write(lake.spark.createDataFrame([tuple(r.values()) for r in results], schema), "dq_results")
    for r in results:
        mark = "PASS" if r["passed"] else ("FAIL" if r["severity"] == "error" else "WARN")
        print(f"[dq] {mark:4} {r['check_name']:<22} failed={r['failed_rows']} {r['detail']}")
    failed = [r["check_name"] for r in results if not r["passed"] and r["severity"] == "error"]
    if failed:
        raise RuntimeError(f"Data quality failed: {failed}")
    return results


# ----------------------------------------------------------------------------- all steps
def run_pipeline(lake: Lake, freshness_hours: float | None = 24) -> dict:
    run_id = new_run_id()
    print(f"=== HFZ lakehouse run {run_id} ({lake.fmt}) ===")
    out = {"run_id": run_id, "bronze": ingest_bronze(lake, run_id)}
    out["silver"] = build_silver(lake, run_id)
    if lake.exists("silver_gate_events"):
        out["gold"] = build_gold(lake, run_id)
        out["dq"] = run_dq(lake, run_id, freshness_hours)
    return out
