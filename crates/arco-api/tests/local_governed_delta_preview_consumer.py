"""Verify the pinned Turntable adapter and BFF range renderer against a serving fixture."""

import argparse
from base64 import b64decode
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import sys
import tempfile
import threading
import time
from types import SimpleNamespace


ADAPTER = "628d6ac717efa0aad9a475e67a984bf45023dd99"
BFF = "35bb69355b40ca2c36ad178d320c4b7f2bf79f53"


def verify(receipt_path, turntable):
    receipt = json.loads(receipt_path.read_text())
    origin = receipt["owner_origin"]
    arco = receipt["turntable_arco"]
    if (not receipt["serve"] or not re.fullmatch(r"http://127\.0\.0\.1:[0-9]{1,5}", origin)
            or arco["endpoint"] != origin + "/api/2.1/unity-catalog"):
        raise ValueError("expected a serving loopback fixture")
    for key in list(os.environ):
        if key.lower().endswith("_proxy"):
            del os.environ[key]
    os.environ["no_proxy"] = "127.0.0.1"

    directory = Path(tempfile.mkdtemp(dir=receipt_path.parent, prefix="consumer-"))
    for commit, name in [
        (ADAPTER, "scripts/surface_query_service.py"),
        (ADAPTER, "scripts/surface_validation_service.py"),
        (BFF, "qualification/axon-preview-session-host/host.py"),
    ]:
        source = directory / name
        source.parent.mkdir(parents=True, exist_ok=True)
        source.write_bytes(subprocess.check_output(["git", "-C", turntable, "show", f"{commit}:{name}"]))
    sys.path.insert(0, str(directory / "scripts"))
    sys.path.insert(0, str(directory / "qualification/axon-preview-session-host"))
    from surface_query_service import PinnedTablePreview
    from surface_validation_service import ArcoClient, ServiceError, SCOPE
    from host import Grant, Preview

    readers = {**receipt["readers"], "activation": receipt["activation"]}
    credentials = {name: {"token_file": reader["token_file"]} for name, reader in readers.items()}
    subjects = {name: {"issuer": "https://turntable-preview.test", "subject": f"subject-{name}",
                       "backend_id": "fixture_backend", "backend_version": 1} for name in ("a", "b")}
    identity = receipt["input_identity"]
    arco = {**arco, "principal": readers["activation"]["principal"], "credential_ref": "activation"}
    scope = dict(zip(SCOPE, ("synthetic_org", "synthetic_app", "synthetic_env", "synthetic_workspace")))
    pin = {"contract_id": "snappy_v0", "table_id": identity["table_id"],
           "delta_version": identity["delta_version"], "expected_snapshot_id": identity["snapshot_id"]}
    dataset = {"arco": arco, "subjects": [
        {"subject": subject, "principal": readers[name]["principal"], "credential_ref": name}
        for name, subject in subjects.items()
    ]}
    client = ArcoClient(credentials)
    adapter = PinnedTablePreview({**pin, "scope": scope, "surface_id": "preview", "dataset_id": "snappy"},
                                 {(*scope.values(), "snappy"): dataset}, client)
    assert client.descriptor(arco, delta_version=0)["input_identity"] == identity

    def dispatch(request, name="a", preparation=None):
        payload = {**pin, "scope": scope, "surface_id": "preview", "subject": subjects[name],
                   "grant_id": f"grant_{name}", "selection_sha256": "1" * 64,
                   "deadline_at_ms": time.time_ns() // 1_000_000 + 6000, "request": request}
        if preparation is not None:
            payload["preparation_id"] = preparation
        return adapter.dispatch("/preview/prepare" if preparation is None else "/preview/objects", payload)

    def control(command):
        with socket.socket(socket.AF_UNIX) as peer:
            peer.settimeout(15)
            peer.connect(receipt["control_socket"])
            peer.sendall((command + "\n").encode())
            peer.shutdown(socket.SHUT_WR)
            with peer.makefile() as reply:
                return int(reply.readline())

    def denied(request, **kwargs):
        before = control("count")
        try:
            dispatch(request, **kwargs)
        except ServiceError as error:
            assert (error.status, error.code) == (403, "FORBIDDEN")
        else:
            raise AssertionError("expected adapter denial")
        assert control("count") == before

    prepared = dispatch({"action": "prepare"})
    assert prepared["input_identity"] == identity
    preparation = prepared["preparation_id"]
    assert dispatch({"action": "list"}, preparation=preparation)["objects"] == receipt["manifest"]
    part = receipt["manifest"][1]
    assert dispatch({"action": "head", "path": part["path"]}, preparation=preparation)["objects"] == [part]
    request = {"action": "range", "path": part["path"], "start": 1, "end": part["byte_size"] - 1}
    owner_range = receipt["ranges"]["parquet_before"]

    # Replace only the Worker bridge. The BFF grant and range renderer are from #88.
    def bridge(_path, _token, payload, _request_id, _deadline):
        assert {key: payload[key] for key in pin} == pin
        assert payload["preparation_id"] == preparation
        return dispatch(payload["request"], preparation=preparation)

    renderer = Preview.__new__(Preview)
    expiry = prepared["expires_at_ms"]
    session = ("fixture-cookie-hash", "subject-a", expiry)
    renderer.pin = pin
    renderer.lock = threading.Lock()
    renderer.grants = {"grant": Grant(session, "request", "fixture-bridge-token", preparation, identity, expiry, expiry)}
    renderer.worker = SimpleNamespace(post=bridge, preview="/preview")

    def checked_range():
        response = dispatch(request, preparation=preparation)
        assert response["input_identity"] == owner_range["owner_input_identity"] == identity
        assert response["object"] == owner_range["owner_object"] == part
        assert response["object_version_sha256"] == owner_range["owner_object_version_sha256"]
        assert response["range"] == owner_range["owner_range"]
        exact = b64decode(response["data_base64"], validate=True)
        assert sha256(exact).hexdigest() == owner_range["range_sha256"]
        status, data, headers = renderer.objects("grant", session, "request", request, time.monotonic() + 6)
        assert status == 206 and data == exact
        assert headers == {"Content-Range": f"bytes 1-{request['end'] - 1}/{part['byte_size']}",
                           "ETag": '"' + part["sha256"] + '"'}
        return {"adapter_input_identity": response["input_identity"], "adapter_object": response["object"],
                "adapter_object_version_sha256": response["object_version_sha256"],
                "range_sha256": sha256(exact).hexdigest(), "bff_status": status, "bff_headers": headers}

    before = checked_range()
    denied({"action": "prepare"}, name="b")
    assert control("revoke") == 204
    try:
        denied(request, preparation=preparation)
    finally:
        assert control("restore") == 204
    after = checked_range()
    assert after == before
    path = directory / "receipt.json"
    path.write_text(json.dumps({"turntable_adapter": ADAPTER, "bff_renderer": BFF,
                                "worker_bridge_substituted": True, "activation_descriptor": 200,
                                "reader_b_prepare": 403, "reader_a_revoked": 403,
                                "analytical_s3_attempts_per_denial": 0,
                                "before": before, "restored_same_preparation": after}, indent=2) + "\n")
    print(path)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--receipt", required=True, type=Path)
    parser.add_argument("--turntable", required=True, type=Path)
    args = parser.parse_args()
    sys.dont_write_bytecode = True
    verify(args.receipt.resolve(strict=True), args.turntable.resolve(strict=True))
