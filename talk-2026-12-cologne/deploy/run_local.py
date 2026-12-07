"""Run the demo pipeline on a laptop — a dry run before Fabric. Needs Java.

    uv run --with "pipetree-meta[spark]==0.1.1" python deploy/run_local.py

Writes demo/data/products.parquet if it's missing; tables land in ./spark-warehouse.
"""

from __future__ import annotations

import logging
import sys
from pathlib import Path

from pipetree import run_pipeline
from pipetree.adapters.spark.adapter import SparkAdapter
from pipetree.adapters.spark.runlog_writer import DeltaRunLogWriter
from pipetree.adapters.spark.session import build_local_session
from pipetree.config.loader import load_config
from pipetree.model import PipelineConfig
from products import products_parquet

DEMO = Path(__file__).resolve().parent.parent / "demo"
CONFIG_PATH = DEMO / "pipeline.yaml"


def main() -> int:
    products_file = DEMO / "data" / "products.parquet"
    if not products_file.exists():
        products_file.write_bytes(products_parquet())

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(name)s: %(message)s")
    spark = build_local_session(app_name="pipetree-talk-demo")

    config = PipelineConfig.from_validated_raw(load_config(CONFIG_PATH))
    adapter = SparkAdapter(spark, systems=config.systems, base_dir=DEMO)
    digest = run_pipeline(CONFIG_PATH, adapter=adapter, run_log_writer=DeltaRunLogWriter(spark))

    if "category" in spark.table("gold.fact_sales").columns:
        spark.sql(
            "SELECT category, ROUND(SUM(amount), 2) AS revenue FROM gold.fact_sales GROUP BY category ORDER BY 2 DESC"
        ).show()

    spark.stop()
    return digest.exit_code


if __name__ == "__main__":
    sys.exit(main())
