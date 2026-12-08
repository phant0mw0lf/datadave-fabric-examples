"""The demo notebook, as cells. `deploy.py` renders it to ipynb and creates it in the
workspace with the lakehouse attached as default — nothing to import or attach by hand.

Interactive on purpose (`%pip`): it is run cell by cell on stage. For a scheduled or
pipeline run, see part 3's notebook (pip in a subprocess) or a Fabric environment.
"""

from __future__ import annotations

PIPETREE_VERSION = "0.1.1"

CELLS: list[tuple[str, str]] = [
    (
        "markdown",
        """# Stop Copy-Pasting Your Pipelines — live demo

Power Platform & Fabric User Group Cologne, 8 Dec 2026 · [datadave.dev/talks](https://datadave.dev/talks)

Runs `Files/pipeline.yaml` on the attached lakehouse `talk_demo`. The live change: add the
blocks from `after/pipeline-additions.yaml`, swap in `after/fact_sales.py`, `deploy.py sync`,
run cell 2 again.""",
    ),
    ("code", f"%pip install pipetree-meta=={PIPETREE_VERSION} --quiet"),
    (
        "code",
        """# loads pipeline.yaml fresh on every run - re-run this cell after a change
from pathlib import Path

from pipetree import run_pipeline
from pipetree.adapters.spark.adapter import SparkAdapter
from pipetree.adapters.spark.runlog_writer import DeltaRunLogWriter
from pipetree.config.loader import load_config
from pipetree.model import PipelineConfig
from pipetree.notebook import LiveGraphView
from pipetree.platform.fabric import FabricPlatform

# Read pipeline.yaml and the logic files through OneLake, not the /lakehouse/default mount:
# the mount keeps a file's old size after `deploy.py sync`, so a longer YAML reads truncated.
import os
import shutil

local = Path("/tmp/talk_demo")
shutil.rmtree(local, ignore_errors=True)
os.makedirs(local)
for part in ("pipeline.yaml", "notebooks"):
    notebookutils.fs.cp(f"{FILES}/{part}", f"file:{local}/{part}", True)  # noqa: F821
config_path = local / "pipeline.yaml"
config = PipelineConfig.from_validated_raw(load_config(config_path))
platform = FabricPlatform(notebookutils, key_vault_url="https://unused.vault.azure.net")  # noqa: F821 - no secrets
adapter = SparkAdapter(spark, systems=config.systems, base_dir=config_path.parent, platform=platform)  # noqa: F821

digest = run_pipeline(
    config_path,
    adapter=adapter,
    run_log_writer=DeltaRunLogWriter(spark),  # noqa: F821
    observer=LiveGraphView(title="Stop copy-pasting your pipelines"),
)""",
    ),
    (
        "code",
        """# revenue by category - after the live change
if "category" in spark.table("gold.fact_sales").columns:  # noqa: F821
    display(spark.sql(\"\"\"
        SELECT category, ROUND(SUM(amount), 2) AS revenue, COUNT(*) AS orders
        FROM gold.fact_sales GROUP BY category ORDER BY revenue DESC
    \"\"\"))  # noqa: F821
else:
    print("no category yet - that's the live change")""",
    ),
    (
        "code",
        """# the run log of the latest run
display(spark.sql(\"\"\"
    SELECT table_fqn, status, attempts, duration_ms, rows_written
    FROM _meta.pipeline_run_log
    WHERE _execution_id = (SELECT MAX(_execution_id) FROM _meta.pipeline_run_log)
    ORDER BY started_at
\"\"\"))  # noqa: F821""",
    ),
]


def build_notebook(lakehouse_id: str, lakehouse_name: str, workspace_id: str) -> dict:
    files = f"abfss://{workspace_id}@onelake.dfs.fabric.microsoft.com/{lakehouse_id}/Files"
    cells = []
    for n, (kind, src) in enumerate(CELLS, start=1):
        src = src.replace("{FILES}", files)
        cell: dict = {
            "cell_type": kind,
            "id": f"talk-demo-{n:02d}",
            "metadata": {},
            "source": src.rstrip("\n").splitlines(keepends=True),
        }
        if kind == "code":
            cell.update(execution_count=None, outputs=[])
        cells.append(cell)
    metadata = {
        "kernel_info": {"name": "synapse_pyspark"},
        "kernelspec": {"name": "synapse_pyspark", "display_name": "Synapse PySpark"},
        "language_info": {"name": "python"},
        "microsoft": {"language": "python", "language_group": "synapse_pyspark"},
        "dependencies": {
            "lakehouse": {
                "default_lakehouse": lakehouse_id,
                "default_lakehouse_name": lakehouse_name,
                "default_lakehouse_workspace_id": workspace_id,
                "known_lakehouses": [{"id": lakehouse_id}],
            }
        },
    }
    return {"cells": cells, "nbformat": 4, "nbformat_minor": 5, "metadata": metadata}
