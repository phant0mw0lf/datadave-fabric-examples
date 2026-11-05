"""Deploy and run the two variants of part 3 in a Fabric workspace.

    uv run --with "pipetree-meta==0.1.1" python deploy/deploy.py deploy --workspace <id>
    uv run --with "pipetree-meta==0.1.1" python deploy/deploy.py run A --workspace <id>
    uv run --with "pipetree-meta==0.1.1" python deploy/deploy.py run B --workspace <id> --faults '{...}'

`deploy`: the lakehouse `part3` (schema-enabled), the pipeline files under `Files/`, the
notebook, and two data pipelines generated from pipeline.yaml - A with one Notebook
activity, B with one Notebook activity per table and `dependsOn` from pipetree's
dependency tree. The generated `pipeline-content.json` of each is written next to this
folder so the post can count their lines. `run`: start one and wait, then print every
activity run with its duration.
"""

from __future__ import annotations

import argparse
import base64
import datetime as dt
import json
import sys
from pathlib import Path

from fabric import Fabric, OneLake, Tokens
from notebook_cells import build_notebook
from pipetree.config.loader import load_config
from pipetree.graph.builder import build_graph
from pipetree.model import PipelineConfig

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
CONFIG = ROOT / "pipeline" / "pipeline.yaml"
LAKEHOUSE = "part3"
NOTEBOOK = "pipetree_run_pipeline"
PIPELINES = {
    "A": "part 3 / A - pipetree, the package",
    "B": "part 3 / B - one activity per table",
}
OUT = {
    "A": ROOT / "a-notebook-activity" / "pipeline-content.json",
    "B": ROOT / "b-activity-per-table" / "pipeline-content.json",
}

RETRIES = 2  # pipetree's default is 3 attempts = 2 retries
RETRY_INTERVAL_SECONDS = 30  # Fabric's minimum


def activity_name(fqn: str) -> str:
    return fqn.replace(".", "__")


def notebook_activity(
    name: str, notebook_id: str, workspace_id: str, select: str, depends_on: list[str]
) -> dict:
    return {
        "name": name,
        "type": "TridentNotebook",
        "dependsOn": [{"activity": d, "dependencyConditions": ["Succeeded"]} for d in depends_on],
        "policy": {"timeout": "0.12:00:00", "retry": RETRIES, "retryIntervalInSeconds": RETRY_INTERVAL_SECONDS,
                   "secureInput": False, "secureOutput": False},
        "typeProperties": {
            "notebookId": notebook_id,
            "workspaceId": workspace_id,
            "parameters": {
                "select": {"value": select, "type": "string"},
                "faults": {"value": "@pipeline().parameters.faults", "type": "Expression"},
                "init": {"value": "@pipeline().parameters.init", "type": "Expression"},
                "max_workers": {"value": "1" if select else "4", "type": "string"},
            },
        },
    }  # fmt: skip


def pipeline_content(variant: str, notebook_id: str, workspace_id: str) -> dict:
    config = PipelineConfig.from_validated_raw(load_config(CONFIG))
    graph = build_graph(config, CONFIG.parent)
    if variant == "A":
        activities = [
            notebook_activity("run_pipeline", notebook_id, workspace_id, "", [])
        ]
    else:
        activities = [
            notebook_activity(
                activity_name(fqn),
                notebook_id,
                workspace_id,
                fqn,
                [activity_name(p) for p in sorted(graph.edges[fqn])],
            )
            for fqn in graph.order
        ]
    return {
        "properties": {
            "description": PIPELINES[variant],
            "parameters": {
                "faults": {"type": "string", "defaultValue": ""},
                "init": {"type": "string", "defaultValue": "false"},
            },
            "activities": activities,
        }
    }


def definition(path: str, content: dict | str, fmt: str | None = None) -> dict:
    raw = content if isinstance(content, str) else json.dumps(content, indent=2)
    d: dict = {
        "parts": [
            {
                "path": path,
                "payload": base64.b64encode(raw.encode()).decode(),
                "payloadType": "InlineBase64",
            }
        ]
    }
    if fmt:
        d["format"] = fmt
    return d


def deploy(fab: Fabric) -> None:
    lake = fab.upsert_item(
        "lakehouses", LAKEHOUSE, creationPayload={"enableSchemas": True}
    )
    print(f"lakehouse {LAKEHOUSE}: {lake['id']}")
    files = OneLake(fab.ws, lake["id"], fab.tokens)
    n = 0
    for p in sorted((ROOT / "pipeline").rglob("*")):
        if p.is_file() and "__pycache__" not in p.parts:
            rel = p.relative_to(ROOT / "pipeline").as_posix()
            files.upload(f"pipeline/{rel}", p.read_bytes())
            n += 1
            if rel.startswith("data/"):
                files.upload(
                    rel, p.read_bytes()
                )  # FabricPlatform resolves `data/x.csv` to Files/data/x.csv
    print(f"uploaded {n} files to Files/pipeline/ (and the CSVs to Files/data/)")

    nb = fab.upsert_item(
        "notebooks",
        NOTEBOOK,
        definition(
            "notebook-content.ipynb",
            json.dumps(build_notebook(lake["id"], LAKEHOUSE, fab.ws), indent=1),
            "ipynb",
        ),
    )
    print(f"notebook {NOTEBOOK}: {nb['id']}")

    for variant, name in PIPELINES.items():
        content = pipeline_content(variant, nb["id"], fab.ws)
        OUT[variant].parent.mkdir(exist_ok=True)
        OUT[variant].write_text(json.dumps(content, indent=2) + "\n")
        item = fab.upsert_item(
            "dataPipelines", name, definition("pipeline-content.json", content)
        )
        lines = OUT[variant].read_text().count("\n")
        print(
            f"pipeline {variant}: {item['id']} ({len(content['properties']['activities'])} activities, {lines} lines)"
        )


def run(fab: Fabric, variant: str, faults: str, init: str) -> int:
    item = fab.find("dataPipelines", PIPELINES[variant])
    if item is None:
        print(
            f"pipeline {PIPELINES[variant]!r} not found: deploy first", file=sys.stderr
        )
        return 2
    started = dt.datetime.now(dt.UTC)
    print(
        f"running {PIPELINES[variant]}" + (f" with faults {faults}" if faults else "")
    )
    job = fab.run_job(
        item["id"], "Pipeline", {"parameters": {"faults": faults, "init": init}}
    )
    ended = dt.datetime.now(dt.UTC)
    print(
        f"pipeline run {job['id']}: {job['status']} in {int((ended - started).total_seconds())}s"
    )
    try:
        runs = fab.activity_runs(
            job["id"],
            (started - dt.timedelta(minutes=5)).isoformat(),
            (ended + dt.timedelta(minutes=5)).isoformat(),
        )
    except (
        Exception
    ) as exc:  # the activity-runs API is newer than the rest; the run itself stands
        print(f"(activity runs not available: {exc})")
        runs = []
    for a in runs:
        s, e = a.get("activityRunStart", ""), a.get("activityRunEnd", "")
        dur = a.get("durationInMs")
        print(
            f"  {a.get('activityName', ''):28s} {a.get('status', ''):10s} {dur // 1000 if dur else '':>5}s  {s[11:19]} - {e[11:19]}  {str(a.get('error', {}).get('message', ''))[:80]}"
        )
    return 0 if job["status"] == "Completed" else 1


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--workspace", required=True, help="Fabric workspace id")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("deploy", parents=[common])
    r = sub.add_parser("run", parents=[common])
    r.add_argument("variant", choices=("A", "B"))
    r.add_argument("--faults", default="", help="JSON, table -> fault spec")
    r.add_argument("--init", default="false")
    a = ap.parse_args(argv)
    fab = Fabric(a.workspace, Tokens())
    if a.cmd == "deploy":
        deploy(fab)
        return 0
    return run(fab, a.variant, a.faults, a.init)


if __name__ == "__main__":
    sys.exit(main())
