"""The one notebook both variants run, as cells. `deploy.py` renders it to ipynb and
creates it in the workspace with the lakehouse attached as default.

- A: a data pipeline with ONE Notebook activity runs it with `select` empty - pipetree
  builds the dependency tree and runs it.
- B: a data pipeline with one Notebook activity PER TABLE runs it with `select=<table>` -
  the pipeline owns the tree, pipetree merges the one table it is given.

`faults` injects part 2's two problems (a throttled source, a malformed export).
"""

from __future__ import annotations

CELLS: list[tuple[str, str, dict]] = [
    (
        "markdown",
        """# pipetree on Fabric - the example pipeline, live

Runs `Files/pipeline/pipeline.yaml` (the seven tables of parts 1 and 2) on the attached
lakehouse and draws the dependency tree under the run cell. Parameters come from the data
pipeline's Notebook activity (variant A: all tables, variant B: one table per activity).
""",
        {},
    ),
    (
        "code",
        """# PARAMETERS CELL (the Notebook activity's base parameters override these)
select = ""  # one table (variant B) or empty (variant A)
faults = ""  # JSON, table -> {"kind": "throttle"|"fail", ...}; empty: none
init = "false"  # "true": full reload
max_workers = "4"
pipetree_version = "0.1.1"
""",
        {"tags": ["parameters"]},
    ),
    (
        "code",
        """# install pipetree from PyPI - pip in a subprocess: a %pip magic restarts the interpreter
# and kills a pipeline-run session
import subprocess
import sys

target = "/tmp/pipetree_site"
proc = subprocess.run(
    [sys.executable, "-m", "pip", "install", "--quiet", "--target", target,
     "--no-warn-script-location", f"pipetree-meta[azure]=={pipetree_version}"],
    capture_output=True, text=True,
)  # fmt: skip
if proc.returncode != 0:
    raise RuntimeError(f"pip install failed:\\n{proc.stdout[-1500:]}\\n{proc.stderr[-2500:]}")
if target not in sys.path:
    sys.path.insert(0, target)
""",
        {},
    ),
    (
        "code",
        """import json
import logging
from pathlib import Path

from pipetree import run_pipeline
from pipetree.adapters.fault import FaultInjectingAdapter, FaultSpec
from pipetree.adapters.spark.adapter import SparkAdapter
from pipetree.adapters.spark.runlog_writer import DeltaRunLogWriter
from pipetree.config.loader import load_config
from pipetree.graph.select import split_names
from pipetree.model import PipelineConfig
from pipetree.notebook import LiveGraphView
from pipetree.platform.fabric import FabricPlatform

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s", force=True)

# Two spellings of the same place: Python file APIs see the mounted default lakehouse,
# FabricPlatform resolves the YAML's relative paths to `Files/<path>` for Spark.
config_path = Path("/lakehouse/default/Files/pipeline/pipeline.yaml")
selected = split_names(select) or None
fault_specs = {t: FaultSpec(**s) for t, s in json.loads(faults or "{}").items()}

config = PipelineConfig.from_validated_raw(load_config(config_path))
platform = FabricPlatform(notebookutils, key_vault_url="https://unused.vault.azure.net")  # noqa: F821 - the example has no secrets
adapter = SparkAdapter(spark, systems=config.systems, base_dir=config_path.parent, platform=platform)  # noqa: F821
if fault_specs:
    adapter = FaultInjectingAdapter(adapter, fault_specs)

title = f"pipetree - {', '.join(selected)}" if selected else "pipetree - the whole tree"
digest = run_pipeline(
    config_path,
    adapter=adapter,
    select=selected,
    init=init.lower() == "true",
    max_workers=int(max_workers),
    run_log_writer=DeltaRunLogWriter(spark),  # noqa: F821
    observer=LiveGraphView(title=title),
)
""",
        {},
    ),
    (
        "code",
        """# A failed table fails the activity (and with it the pipeline run).
if digest.exit_code != 0:
    raise RuntimeError(f"pipetree run {digest.execution_id} FAILED (exit code {digest.exit_code})")
""",
        {},
    ),
]


def build_notebook(lakehouse_id: str, lakehouse_name: str, workspace_id: str) -> dict:
    cells = []
    for n, (kind, src, meta) in enumerate(CELLS, start=1):
        cell: dict = {
            "cell_type": kind,
            "id": f"pipetree-part3-{n:02d}",
            "metadata": meta,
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
