"""Set up the live demo of the talk in a Fabric workspace — no manual uploads.

    export WS=<workspace id>
    uv run --with "pipetree-meta==0.1.1" --with pyarrow python deploy/deploy.py deploy --workspace $WS
    uv run --with "pipetree-meta==0.1.1" --with pyarrow python deploy/deploy.py sync   --workspace $WS
    uv run --with "pipetree-meta==0.1.1" --with pyarrow python deploy/deploy.py reset  --workspace $WS

`deploy`: the schema-enabled lakehouse `talk_demo`, `demo/` uploaded to its `Files/`
(pipeline.yaml, data/, notebooks/, after/), `data/products.parquet` generated, and the
notebook `talk_demo` with that lakehouse attached as default. Safe to run again.

`sync`: upload only `pipeline.yaml` and `notebooks/` — the live step after editing them
locally. Then re-run the notebook's run cell.

`reset`: delete the lakehouse (all tables, run log, files) and the notebook, then `deploy`
again (waiting out the few minutes Fabric blocks a deleted item's name). Afterwards
`git checkout demo/` puts the local files back to the starting point (once the folder is committed).

The Fabric REST and OneLake helpers are part 3's (`../pipeline-engineering-part-3/deploy/fabric.py`);
`az login` into the workspace's tenant first.
"""

from __future__ import annotations

import argparse
import base64
import json
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
DEMO = ROOT / "demo"
sys.path.insert(0, str(ROOT.parent / "pipeline-engineering-part-3" / "deploy"))

from fabric import Fabric, FabricError, OneLake, Tokens  # noqa: E402
from notebook import build_notebook  # noqa: E402
from products import products_parquet  # noqa: E402

LAKEHOUSE = "talk_demo"
NOTEBOOK = "talk_demo"


def _files(subset: tuple[str, ...] | None = None) -> list[Path]:
    out = []
    for p in sorted(DEMO.rglob("*")):
        if not p.is_file() or "__pycache__" in p.parts or p.name.startswith("."):
            continue
        rel = p.relative_to(DEMO).as_posix()
        if subset is None or any(rel == s or rel.startswith(f"{s}/") for s in subset):
            out.append(p)
    return out


def upload(files: OneLake, subset: tuple[str, ...] | None = None) -> None:
    for p in _files(subset):
        rel = p.relative_to(DEMO).as_posix()
        files.upload(rel, p.read_bytes())
        print(f"  Files/{rel}")


def _definition(nb_doc: dict) -> dict:
    raw = json.dumps(nb_doc, indent=1)
    return {
        "format": "ipynb",
        "parts": [
            {
                "path": "notebook-content.ipynb",
                "payload": base64.b64encode(raw.encode()).decode(),
                "payloadType": "InlineBase64",
            }
        ],
    }


def _upsert_lakehouse(fab: Fabric, wait_s: int = 900) -> dict:
    """After a delete, Fabric keeps the name blocked for a few minutes (HTTP 409,
    ItemDisplayNameNotAvailableYet, retriable) - wait it out instead of failing."""
    start = time.monotonic()
    while True:
        try:
            return fab.upsert_item("lakehouses", LAKEHOUSE, creationPayload={"enableSchemas": True})
        except FabricError as exc:
            if "ItemDisplayNameNotAvailableYet" not in str(exc) or time.monotonic() - start > wait_s:
                raise
            print(f"  name {LAKEHOUSE!r} not available yet after the delete, waiting ({int(time.monotonic() - start)}s)")
            time.sleep(30)


def deploy(fab: Fabric) -> None:
    lake = _upsert_lakehouse(fab)
    print(f"lakehouse {LAKEHOUSE}: {lake['id']}")
    files = OneLake(fab.ws, lake["id"], fab.tokens)
    upload(files)
    files.upload("data/products.parquet", products_parquet())
    print("  Files/data/products.parquet (generated)")
    nb = fab.upsert_item("notebooks", NOTEBOOK, _definition(build_notebook(lake["id"], LAKEHOUSE, fab.ws)))
    print(f"notebook {NOTEBOOK}: {nb['id']} (lakehouse {LAKEHOUSE} attached)")


def sync(fab: Fabric) -> int:
    lake = fab.find("lakehouses", LAKEHOUSE)
    if lake is None:
        print("lakehouse not found: deploy first", file=sys.stderr)
        return 2
    upload(OneLake(fab.ws, lake["id"], fab.tokens), ("pipeline.yaml", "notebooks"))
    return 0


def reset(fab: Fabric) -> None:
    for kind, name in (("notebooks", NOTEBOOK), ("lakehouses", LAKEHOUSE)):
        item = fab.find(kind, name)
        if item is not None:
            fab.call("DELETE", f"{kind}/{item['id']}", expect=(200,))
            print(f"deleted {kind[:-1]} {name}")
    deploy(fab)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("cmd", choices=("deploy", "sync", "reset"))
    ap.add_argument("--workspace", required=True, help="Fabric workspace id")
    a = ap.parse_args(argv)
    fab = Fabric(a.workspace, Tokens())
    if a.cmd == "deploy":
        deploy(fab)
        return 0
    if a.cmd == "sync":
        return sync(fab)
    reset(fab)
    return 0


if __name__ == "__main__":
    sys.exit(main())
