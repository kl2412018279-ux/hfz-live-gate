"""Run the whole Bronze -> Silver -> Gold -> DQ pipeline on your laptop.

  python lakehouse/run_local.py                      # Delta Lake (default)
  python lakehouse/run_local.py --format parquet     # no Delta jars needed
  python lakehouse/run_local.py --show               # print a few Gold rows at the end
"""
import argparse
import os
import sys
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from pyspark.sql import SparkSession  # noqa: E402

from hfz_lakehouse import Lake, run_pipeline  # noqa: E402


def get_spark(fmt: str) -> SparkSession:
    # Windows: make Spark use THIS venv's Python, not a missing "python3"
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    b = (SparkSession.builder.master("local[2]").appName("hfz-lakehouse")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "4")
         .config("spark.ui.showConsoleProgress", "false"))
    if fmt == "delta":
        from delta import configure_spark_with_delta_pip
        b = (b.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
              .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
        b = configure_spark_with_delta_pip(b)
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


if __name__ == "__main__":
    here = os.path.dirname(os.path.abspath(__file__))
    p = argparse.ArgumentParser()
    p.add_argument("--root", default=os.path.join(os.path.dirname(here), "lakehouse_data"))
    p.add_argument("--format", choices=["delta", "parquet"], default="delta")
    p.add_argument("--show", action="store_true")
    a = p.parse_args()

    spark = get_spark(a.format)
    root = Path(a.root).resolve()
    root.mkdir(parents=True, exist_ok=True)
    lake = Lake(spark, root.as_uri(), a.format)        # file:///C:/Users/... works on Windows and Linux
    run_pipeline(lake)
    if a.show:
        lake.read("agg_gate_hourly").orderBy("date", "hour", "gate_id").show(8)
        lake.read("dq_results").orderBy("checked_at").show(20, truncate=False)
    spark.stop()
