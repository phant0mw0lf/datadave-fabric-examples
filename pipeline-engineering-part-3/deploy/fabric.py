"""The Fabric REST API and OneLake, with `az` tokens. Nothing else is needed."""

from __future__ import annotations

import json
import subprocess
import time
import urllib.error
import urllib.request
from typing import NamedTuple

FABRIC_API = "https://api.fabric.microsoft.com/v1"
ONELAKE = "https://onelake.dfs.fabric.microsoft.com"
FABRIC_RESOURCE = "https://api.fabric.microsoft.com"
STORAGE_RESOURCE = "https://storage.azure.com"


class FabricError(RuntimeError):
    pass


class Response(NamedTuple):
    status: int
    headers: dict[str, str]
    body: bytes

    def json(self) -> dict:
        return json.loads(self.body) if self.body else {}

    def text(self) -> str:
        return self.body.decode(errors="replace")


def http(
    method: str,
    url: str,
    token: str,
    body: bytes | None = None,
    headers: dict | None = None,
) -> Response:
    h = {"Authorization": f"Bearer {token}", **(headers or {})}
    if body is not None:
        h.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=body, headers=h, method=method)
    try:
        with urllib.request.urlopen(req, timeout=300) as r:
            return Response(
                r.status, {k.lower(): v for k, v in r.headers.items()}, r.read()
            )
    except urllib.error.HTTPError as exc:
        return Response(
            exc.code, {k.lower(): v for k, v in exc.headers.items()}, exc.read()
        )


class Tokens:
    """One `az account get-access-token` per audience, refreshed every 10 minutes."""

    def __init__(self) -> None:
        self._cache: dict[str, tuple[str, float]] = {}

    def __call__(self, resource: str) -> str:
        hit = self._cache.get(resource)
        if hit is None or time.monotonic() - hit[1] > 600:
            out = subprocess.run(
                ["az", "account", "get-access-token", "--resource", resource, "--query", "accessToken", "-o", "tsv"],
                check=True, capture_output=True, text=True,
            )  # fmt: skip
            hit = (out.stdout.strip(), time.monotonic())
            self._cache[resource] = hit
        return hit[0]


class Fabric:
    def __init__(self, workspace_id: str, tokens: Tokens | None = None) -> None:
        self.ws = workspace_id
        self.tokens = tokens or Tokens()

    def call(
        self, method: str, path: str, payload: object | None = None, *, expect=(200,)
    ) -> Response:
        url = (
            path
            if path.startswith("http")
            else f"{FABRIC_API}/workspaces/{self.ws}/{path}"
        )
        body = None if payload is None else json.dumps(payload).encode()
        r = http(method, url, self.tokens(FABRIC_RESOURCE), body)
        if r.status not in expect:
            raise FabricError(f"{method} {url} -> HTTP {r.status}: {r.text()[:500]}")
        return r

    def lro(self, r: Response, timeout: float = 600) -> dict:
        """The result of a call that may be long-running (202 + Location)."""
        if r.status in (200, 201):
            return r.json()
        loc = r.headers.get("location")
        if r.status != 202 or not loc:
            raise FabricError(f"unexpected HTTP {r.status}: {r.text()[:300]}")
        start = time.monotonic()
        while True:
            time.sleep(float(r.headers.get("retry-after", 3)))
            doc = self.call("GET", loc).json()
            status = doc.get("status")
            if status == "Succeeded":
                return self.call("GET", f"{loc}/result").json()
            if status in ("Failed", "Cancelled"):
                raise FabricError(
                    f"long-running operation {status}: {json.dumps(doc.get('error', doc))}"
                )
            if time.monotonic() - start > timeout:
                raise FabricError(
                    f"long-running operation still {status} after {int(timeout)}s"
                )

    def items(self, kind: str) -> list[dict]:
        out: list[dict] = []
        doc = self.call("GET", kind).json()
        out += doc.get("value", [])
        while doc.get("continuationToken"):
            doc = self.call(
                "GET", f"{kind}?continuationToken={doc['continuationToken']}"
            ).json()
            out += doc.get("value", [])
        return out

    def find(self, kind: str, display_name: str) -> dict | None:
        return next(
            (i for i in self.items(kind) if i["displayName"] == display_name), None
        )

    def upsert_item(
        self, kind: str, display_name: str, definition: dict | None = None, **props
    ) -> dict:
        """Create the item, or update its definition when it exists. Returns the item."""
        item = self.find(kind, display_name)
        if item is None:
            payload = {"displayName": display_name, **props}
            if definition:
                payload["definition"] = definition
            return self.lro(self.call("POST", kind, payload, expect=(200, 201, 202)))
        if definition:
            self.lro(
                self.call(
                    "POST",
                    f"{kind}/{item['id']}/updateDefinition",
                    {"definition": definition},
                    expect=(200, 202),
                )
            )
        return item

    def run_job(
        self,
        item_id: str,
        job_type: str,
        execution_data: dict | None = None,
        *,
        poll: float = 15,
        timeout: float = 1800,
    ) -> dict:
        """Start a job on an item and wait; returns the final job instance."""
        payload = {"executionData": execution_data} if execution_data else {}
        r = self.call(
            "POST",
            f"items/{item_id}/jobs/instances?jobType={job_type}",
            payload,
            expect=(202,),
        )
        loc = r.headers.get("location")
        if not loc:
            raise FabricError("the job start returned no Location header")
        start, last = time.monotonic(), None
        while True:
            time.sleep(poll)
            doc = self.call("GET", loc).json()
            status = doc.get("status")
            if status != last:
                print(
                    f"  [{int(time.monotonic() - start):>4}s] {status}"
                    + (
                        f" {json.dumps(doc.get('failureReason'))}"
                        if doc.get("failureReason")
                        else ""
                    )
                )
                last = status
            if status in ("Completed", "Failed", "Cancelled", "Deduped"):
                return doc
            if time.monotonic() - start > timeout:
                raise FabricError(f"job still {status} after {int(timeout)}s: {loc}")

    def activity_runs(self, run_id: str, after: str, before: str) -> list[dict]:
        """The activity runs of a pipeline run (the data pipeline's own API)."""
        r = self.call(
            "POST",
            f"datapipelines/pipelineruns/{run_id}/queryactivityruns",
            {"filters": [], "orderBy": [{"orderBy": "ActivityRunStart", "order": "ASC"}],
             "lastUpdatedAfter": after, "lastUpdatedBefore": before},
            expect=(200,),
        )  # fmt: skip
        doc = r.json()
        return doc if isinstance(doc, list) else doc.get("value", [])


class OneLake:
    """Files of a lakehouse through the OneLake DFS endpoint."""

    def __init__(self, workspace_id: str, lakehouse_id: str, tokens: Tokens) -> None:
        self.base = f"{ONELAKE}/{workspace_id}/{lakehouse_id}/Files"
        self.tokens = tokens

    def _call(
        self, method: str, url: str, body: bytes | None, what: str, ok: tuple
    ) -> Response:
        headers = {"Content-Type": "application/octet-stream"} if body else None
        r = http(method, url, self.tokens(STORAGE_RESOURCE), body, headers)
        if r.status not in ok:
            raise FabricError(f"OneLake {what}: HTTP {r.status} {r.text()[:200]}")
        return r

    def upload(self, path: str, content: bytes) -> None:
        url = f"{self.base}/{path}"
        self._call("PUT", f"{url}?resource=file", b"", f"create {path}", (200, 201))
        self._call(
            "PATCH",
            f"{url}?action=append&position=0",
            content,
            f"append {path}",
            (200, 202),
        )
        self._call(
            "PATCH",
            f"{url}?action=flush&position={len(content)}",
            b"",
            f"flush {path}",
            (200,),
        )

    def delete(self, path: str) -> None:
        self._call(
            "DELETE", f"{self.base}/{path}", None, f"delete {path}", (200, 202, 404)
        )
