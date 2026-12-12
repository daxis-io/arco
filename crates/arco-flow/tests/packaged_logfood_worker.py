"""Synthetic Usage rollup worker for the packaged Logfood process proof."""

from __future__ import annotations

import json
import re
from collections import defaultdict
from hashlib import sha256
from http import HTTPStatus
from http.client import HTTPException
from typing import TYPE_CHECKING, Any, TypedDict
from urllib.parse import quote, urlencode

import pyarrow as pa
import pyarrow.parquet as pq
from representative_callback_proxy import exchange

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

ASSET = "analytics.surface_usage_hourly"
ACTIVITY_EVENTS = "/api/v1/event-streams/query-activity/events"
HOUR_MS = 3_600_000
MAX_HOUR_START_MS = 281_474_976_710_655
MAX_PAGE_LIMIT = 50
COUNTERS = {
    ("admission", "admitted"): "admitted",
    ("admission", "denied"): "admission_denied",
    ("execution", "succeeded"): "executed",
    ("execution", "failed"): "execution_failed",
    ("delivery", "authorized"): "delivery_authorized",
    ("delivery", "denied"): "delivery_denied",
}
USAGE_SCHEMA = pa.schema(
    [
        pa.field("workspace_id", pa.string(), nullable=False),
        pa.field("hour_start_ms", pa.int64(), nullable=False),
        pa.field("surface_id", pa.string(), nullable=False),
        pa.field("release_id", pa.string(), nullable=True),
        pa.field("source_delta_version", pa.int64(), nullable=False),
        *(pa.field(name, pa.int64(), nullable=False) for name in COUNTERS.values()),
    ]
)


class StagedOutput(TypedDict):
    """Storage adapter version and digest and length from the staged object read-back."""

    readBackSha256: str
    readBackByteSize: int
    objectVersion: str


def _json_request(
    port: int,
    method: str,
    path: str,
    token: str,
    operation: str,
    payload: dict[str, object] | None = None,
) -> dict[str, Any]:
    headers = {"Authorization": f"Bearer {token}"}
    if payload is not None:
        headers["Content-Type"] = "application/json"
    body = json.dumps(payload).encode() if payload is not None else None
    try:
        status, _, response = exchange(port, method, path, headers, body)  # type: ignore[no-untyped-call]
        if status != HTTPStatus.OK:
            msg = f"{operation} returned HTTP {status}"
            raise RuntimeError(msg)
        document = json.loads(response)
    except (OSError, HTTPException, ValueError):
        msg = f"{operation} failed to return valid JSON"
        raise RuntimeError(msg) from None
    if not isinstance(document, dict):
        msg = f"{operation} did not return a JSON object"
        raise RuntimeError(msg)
    return document


def _pinned_rollup(
    api_port: int,
    token: str,
    workspace: str,
    pin: str,
    hour: int,
    page_limit: int,
) -> tuple[int, int, list[dict[str, object]]]:
    query: dict[str, str | int] = {"pinId": pin, "limit": page_limit}
    version: int | None = None
    before: int | None = None
    page_count = 0
    groups: dict[tuple[str, str | None], dict[str, set[str]]] = defaultdict(
        lambda: defaultdict(set),
    )
    while True:
        page = _json_request(
            api_port,
            "GET",
            f"{ACTIVITY_EVENTS}?{urlencode(query)}",
            token,
            "Activity page",
        )
        page_count += 1
        published = page["publishedVersion"]
        if type(published) is not int or published < 0 or version not in (None, published):
            msg = "Activity pages disagree on the pinned version"
            raise ValueError(msg)
        version = published
        if before is None:
            before = published + 1
        for row in page["events"]:
            if row["workspaceId"] != workspace or not 1 <= row["commitVersion"] < before:
                msg = "Activity row is outside the dispatch Workspace or pinned page"
                raise ValueError(msg)
            event = row["event"]
            if hour <= event["occurredAtMs"] < hour + HOUR_MS:
                fields = event["fields"]
                counter = COUNTERS[fields["stage"], fields["outcome"]]
                group = groups[fields["surface_id"], fields["release_id"]]
                group[counter].add(fields["operation_id"])

        cursor = page["nextBeforeVersion"]
        if cursor is None:
            break
        if type(cursor) is not int or not 1 < cursor < before:
            msg = "Activity pagination cursor did not advance"
            raise ValueError(msg)
        before = cursor
        query["beforeVersion"] = cursor

    rows: list[dict[str, object]] = [
        {
            "workspace_id": workspace,
            "hour_start_ms": hour,
            "surface_id": surface,
            "release_id": release,
            "source_delta_version": version,
            **{name: len(group.get(name, ())) for name in COUNTERS.values()},
        }
        for (surface, release), group in sorted(
            groups.items(),
            key=lambda item: (
                item[0][0],
                item[0][1] is not None,
                item[0][1] or "",
            ),
        )
    ]
    return version, page_count, rows


def run_dispatch(
    envelope: dict[str, Any],
    *,
    api_port: int,
    source_token_file: Path,
    stage_output: Callable[[str, bytes], StagedOutput],
    page_limit: int = 8,
) -> dict[str, object]:
    """Run one actual dispatch and return credential-free evidence.

    The launcher supplies the loopback API port and an Activity SELECT token file.
    The fixture writer stages the supplied Parquet under the given Workspace-relative
    path and returns its read-back SHA-256, byte length, and opaque adapter version.
    The worker checks the read-back before submitting the descriptor for Flow verification.
    The accepted transform digest is configuration metadata for the fixture.
    """
    if envelope["callbackBaseUrl"] != f"http://127.0.0.1:{api_port}":
        msg = "Logfood dispatch callback must match the configured loopback API"
        raise ValueError(msg)
    run_id = envelope["runId"]
    if envelope["taskKey"] != ASSET or not re.fullmatch(r"[A-Za-z0-9_-]+", run_id):
        msg = "Logfood dispatch does not identify the Usage task and a safe run ID"
        raise ValueError(msg)
    accepted = envelope["payload"]["asset"]["execution"]["payload"]
    pin, hour, configured_transform = (
        accepted["streamPinId"],
        accepted["hourStartMs"],
        accepted["transformSha256"],
    )
    if (
        not re.fullmatch(r"[0-9a-f]{64}", pin)
        or type(hour) is not int
        or not 0 <= hour <= MAX_HOUR_START_MS
        or hour % HOUR_MS
        or not re.fullmatch(r"[0-9a-f]{64}", configured_transform)
        or not 1 <= page_limit <= MAX_PAGE_LIMIT
    ):
        msg = "Logfood dispatch pin, hour, transform, or page limit is invalid"
        raise ValueError(msg)
    source_token = source_token_file.read_text().strip()
    task_token = envelope["taskToken"]
    if not source_token or source_token == task_token:
        msg = "Logfood worker requires a separate Activity SELECT credential"
        raise ValueError(msg)
    task_path = "/api/v1/tasks/" + quote(envelope["taskId"], safe="")
    identity = {
        "attempt": envelope["attempt"],
        "attemptId": envelope["attemptId"],
        "workerId": "packaged-logfood-worker",
    }
    started = _json_request(
        api_port,
        "POST",
        f"{task_path}/started",
        task_token,
        "Task started",
        identity,
    )
    if started.get("acknowledged") is not True:
        msg = "Flow did not acknowledge the start of this attempt"
        raise RuntimeError(msg)

    # shortcut: bounded synchronous fixture, add heartbeats for work near lease expiry.
    version, pages, rows = _pinned_rollup(
        api_port,
        source_token,
        envelope["workspaceId"],
        pin,
        hour,
        page_limit,
    )
    sink = pa.BufferOutputStream()
    pq.write_table(pa.Table.from_pylist(rows, schema=USAGE_SCHEMA), sink)
    parquet: bytes = sink.getvalue().to_pybytes()
    checksum = sha256(parquet).hexdigest()
    byte_size = len(parquet)
    object_path = f"outputs/usage/{run_id}.parquet"
    staged: object = stage_output(object_path, parquet)
    if not isinstance(staged, dict):
        msg = "Logfood fixture writer returned no read-back metadata"
        raise RuntimeError(msg)
    object_version = staged.get("objectVersion")
    if not isinstance(object_version, str) or not object_version.strip():
        msg = "Logfood fixture writer returned no storage object version"
        raise RuntimeError(msg)
    read_back_size = staged.get("readBackByteSize")
    if (
        staged.get("readBackSha256") != checksum
        or type(read_back_size) is not int
        or read_back_size != byte_size
    ):
        msg = "Logfood fixture writer read-back does not match the materialized Parquet"
        raise RuntimeError(msg)
    publication = {
        "version": 1,
        "manifestId": f"sha256:{checksum}",
        "objectPath": object_path,
        "objectVersion": object_version,
        "checksumSha256": checksum,
        "byteSize": byte_size,
        "format": "parquet",
        "schemaRef": f"sha256:{checksum}#parquet-schema",
    }
    reply = _json_request(
        api_port,
        "POST",
        f"{task_path}/completed",
        task_token,
        "Task completed",
        {
            **identity,
            "outcome": "SUCCEEDED",
            "output": {"rowCount": len(rows), "byteSize": byte_size, "publication": publication},
        },
    )
    if reply.get("acknowledged") is not True or reply.get("finalState") != "SUCCEEDED":
        msg = "Flow did not acknowledge successful completion of this attempt"
        raise RuntimeError(msg)
    return {
        "runId": run_id,
        "taskId": envelope["taskId"],
        "dispatchId": envelope["dispatchId"],
        **identity,
        "streamPinId": pin,
        "hourStartMs": hour,
        "configuredTransformSha256": configured_transform,
        "sourceDeltaVersion": version,
        "pageCount": pages,
        "rowCount": len(rows),
        "publication": publication,
    }
