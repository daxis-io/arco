"""Run the pinned binaries against fresh byte-identical copies of one MinIO fixture."""

import base64
import hashlib
import json
import secrets
import shutil
import subprocess
import sys
import time
import uuid
from contextlib import contextmanager
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

import boto3

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from flow_dogfood_stack import clean_environment, hs256_jwt

ENDPOINT = "http://127.0.0.1:9000"
API = "http://127.0.0.1:18080"
OWNER = "fixture-owner"
ROOT = "tenant=acme/workspace=analytics/"
MARKER = ROOT + "manifests/format-capability-marker.json"
NS = "/api/v1/namespaces"
TABLE = NS + "/sales/tables/orders"
CAT = "/api/v1/catalogs"
BODY = {"name": "bound_catalog"}
S3_ARGS = {
    "endpoint_url": ENDPOINT,
    "region_name": "us-east-1",
    "aws_access_key_id": "arco-emulator",
    "aws_secret_access_key": "arco-emulator-password",
}


def require(ok, reason):
    if not ok:
        raise RuntimeError(str(reason))


def signed(secret, subject, audience):
    now = int(time.time())
    return hs256_jwt(
        secret,
        {
            "sub": subject,
            "tenant": "acme",
            "workspace": "analytics",
            "iss": "qualification",
            "aud": audience,
            "iat": now,
            "nbf": now - 1,
            "exp": now + 1800,
        },
    )


def http(method, path, secret, payload=None, key=None, subject=OWNER):
    headers = {
        "Authorization": "Bearer " + signed(secret, subject, "api"),
        "Content-Type": "application/json",
        "X-Tenant-Id": "acme",
        "X-Workspace-Id": "analytics",
    }
    if key:
        headers["Idempotency-Key"] = key
    request = Request(
        API + path,
        headers=headers,
        method=method,
        data=json.dumps(payload).encode() if payload is not None else None,
    )
    try:
        response = urlopen(request, timeout=45)
    except HTTPError as error:
        response = error
    with response:
        return response.status, json.load(response)


@contextmanager
def service(binary, env, port, args=()):
    with subprocess.Popen([binary, *args], env=env) as process:
        try:
            for _ in range(200):
                require(
                    process.poll() is None,
                    f"{binary.name} startup exit {process.returncode}",
                )
                try:
                    with urlopen(
                        f"http://127.0.0.1:{port}/health", timeout=1
                    ) as response:
                        if response.status == 200:
                            break
                except (OSError, URLError):
                    time.sleep(0.1)
            else:
                raise RuntimeError(f"{binary.name} startup timed out")
            yield
        finally:
            process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()


def inventory(s3, bucket):
    objects = {}
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            data = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
            objects[key] = hashlib.sha256(data).hexdigest()
    return objects


def clean_error(body):
    result = dict(body)
    for key in list(result):
        if key.lower().replace("_", "") == "requestid":
            del result[key]
    return result


def verdicts(record, initial, control):
    read, mutation, replay, projection = (
        record[k] for k in ("read", "mutate", "replay", "project")
    )
    rewritten = mutation["after"]
    projected = projection["after"]
    owners = ("table_owner", "namespace_owner")

    def check(ok):
        return "pass" if ok else "fail"

    rewrite_ok = (
        mutation["status"] == 200
        and rewritten.get("id") == initial["id"]
        and rewritten.get("description") == "changed"
        and all(rewritten.get(k) == initial[k] for k in owners)
    )
    if control:
        published = (
            projection["exit"] == 0 and projected.get("projected_table_owner") == OWNER
        )
    else:
        published = (
            projection["status"] == 200
            and projected.get("snapshot", 0) > initial["snapshot"]
        )
    publication_ok = (
        published
        and projected.get("projection_owner") == OWNER
        and all(projected.get(k) == initial[k] for k in owners)
    )
    if replay["different_subject"] == "untested":
        isolation = "untested"
    elif (
        replay["same_subject"] == replay["different_subject"] == 503
        and replay["errors_match"]
        and not replay["disclosed_id"]
        and replay["same_error"] == replay["different_error"]
    ):
        isolation = (
            "integrity refusal before replay"
            if replay["same_error"]["code"] == "CATALOG_AUTHORITY_CORRUPT"
            else "format refusal before replay"
        )
    else:
        isolation = check(
            replay["same_subject"] == 201
            and replay["same_id"]
            and replay["different_subject"]
            == replay["control_status"]
            == (412 if control else 409)
            and replay["errors_match"]
            and not replay["disclosed_id"]
        )
    return {
        "read": check(
            read["status"] == 200
            and read["matches_id"]
            and read["body"].get("description") == initial["description"]
        ),
        "rewrite": check(rewrite_ok),
        "binding": isolation,
        "republish": check(publication_ok),
    }


def main(binroot, out):
    out.mkdir()
    for role in ("writer", "reader", "tagged"):
        for name in ("identity.txt", "features.txt", "SHA256SUMS"):
            shutil.copyfile(
                binroot / ("binary-" + role) / name, out / (role + "-" + name)
            )
    for profile in ("tier1", "control"):
        exercise(binroot, out, profile)


def exercise(binroot, out, profile, roles=("writer", "reader", "tagged")):
    control = profile == "control"
    run = uuid.uuid4().hex[:12]
    seed = f"r0-{run}-seed"
    secret, internal, task = (secrets.token_hex(32) for _ in range(3))
    key = "01941234-5678-7def-8abc-1234567890b1"
    env = {
        **clean_environment(),
        "AWS_ENDPOINT": ENDPOINT,
        "AWS_ALLOW_HTTP": "true",
        "AWS_ACCESS_KEY_ID": S3_ARGS["aws_access_key_id"],
        "AWS_SECRET_ACCESS_KEY": S3_ARGS["aws_secret_access_key"],
        "AWS_REGION": "us-east-1",
        "AWS_EC2_METADATA_DISABLED": "true",
        "ARCO_STORAGE_BUCKET": "s3://" + seed,
        "ARCO_ENVIRONMENT": "dev",
        "ARCO_API_PUBLIC": "false",
        "ARCO_DEBUG": "false",
        "ARCO_UNITY_CATALOG_ENABLED": "true",
        "ARCO_ICEBERG_ENABLED": "true",
        "ARCO_ICEBERG_ALLOW_WRITE": "true",
        "ARCO_ICEBERG_ALLOW_NAMESPACE_CRUD": "true",
        "ARCO_HTTP_PORT": "18080",
        "ARCO_GRPC_PORT": "19090",
        "ARCO_BIND_IP": "127.0.0.1",
        "ARCO_JWT_SECRET": secret,
        "ARCO_JWT_ISSUER": "qualification",
        "ARCO_JWT_AUDIENCE": "api",
        "ARCO_TASK_TOKEN_SECRET": task,
        "ARCO_TASK_TOKEN_ISSUER": "qualification",
        "ARCO_TASK_TOKEN_AUDIENCE": "worker",
        "ARCO_TENANT_ID": "acme",
        "ARCO_WORKSPACE_ID": "analytics",
        "ARCO_INTERNAL_AUTH_ISSUER": "qualification",
        "ARCO_INTERNAL_AUTH_AUDIENCE": "compactor",
        "ARCO_INTERNAL_AUTH_ALLOWED_SUBS": "fixture-client",
        "ARCO_INTERNAL_AUTH_ENFORCE": "true",
        "ARCO_INTERNAL_AUTH_ALLOW_HS256": "true",
        "ARCO_INTERNAL_AUTH_HS256_SECRET": internal,
        "ARCO_COMPACTOR_AUTH_STATIC_BEARER_TOKEN": signed(
            internal, "fixture-client", "compactor"
        ),
        "ARCO_COMPACTOR_REPAIR_AUTOMATION_MODE": "disabled",
    }
    if control:
        env.update(
            ARCO_CATALOG_CONTROL_V1_TENANT_ID="acme",
            ARCO_CATALOG_CONTROL_V1_WORKSPACE_ID="analytics",
            ARCO_CATALOG_CONTROL_V1_CURSOR_KEY=base64.b64encode(
                secrets.token_bytes(32)
            ).decode(),
            ARCO_CONTROL_STORE_MAINTENANCE_BINDING=base64.b64encode(
                secrets.token_bytes(32)
            ).decode(),
        )
    inspect = "inspect-control" if control else "inspect"
    s3 = boto3.client("s3", **S3_ARGS)
    writer = binroot / "binary-writer"
    s3.create_bucket(Bucket=seed)

    def fixture(cmd, bucket, *args):
        output = subprocess.check_output(
            [writer / "release_zero_fixture", cmd, *args],
            env={**env, "ARCO_STORAGE_BUCKET": "s3://" + bucket},
            timeout=75,
        )
        return json.loads(output) if output.strip() else None

    fixture("marker", seed)
    with service(writer / "arco-api", env, 18080):
        if control:
            status, created = http("POST", CAT, secret, {"name": "default"})
            require(status == 201, (status, created))
        for path, data, receipt in [
            (NS, {"name": "sales"}, None),
            (
                NS + "/sales/tables",
                {
                    "name": "orders",
                    "description": "initial",
                    "columns": [
                        {"name": "id", "data_type": "INT64", "nullable": False}
                    ],
                },
                None,
            ),
            (CAT, BODY, key),
        ]:
            status, created = http("POST", path, secret, data, receipt)
            require(status == 201, (path, status, created))
        catalog_id = created["id"]
        protocols = {}
        if not control:
            table_id = http("GET", TABLE, secret)[1]["id"]
            fixture("delta-access", seed, table_id)
            commit = f"/api/v1/delta/tables/{table_id}/commits"
            status, stage = http(
                "POST",
                commit + "/stage",
                secret,
                {"payload": '{"commitInfo":{"timestamp":42}}\n'},
            )
            require(status == 200, (status, stage))
            delta = {
                "read_version": -1,
                "staged_path": stage["staged_path"],
                "staged_version": stage["staged_version"],
            }
            for name, path, payload, mismatch in [
                (
                    "uc",
                    "/api/2.1/unity-catalog/catalogs",
                    {"name": "uc_bound"},
                    {"name": "uc_other"},
                ),
                (
                    "iceberg",
                    "/iceberg/v1/arco/namespaces",
                    {"namespace": ["ice_bound"], "properties": {}},
                    {"namespace": ["ice_other"], "properties": {}},
                ),
                ("delta", commit, delta, {**delta, "read_version": 1}),
            ]:
                ms = time.time_ns() // 1_000_000
                receipt_key = {
                    "delta": f"{ms >> 16:08x}-{ms & 0xFFFF:04x}-7def-8abc-1234567890c3",
                    "uc": "01941234-5678-7def-8abc-1234567890c1",
                    "iceberg": "01941234-5678-7def-8abc-1234567890c2",
                }[name]
                status, response = http("POST", path, secret, payload, receipt_key)
                require(200 <= status < 300, (name, status, response))
                protocols[name] = (
                    path,
                    payload,
                    mismatch,
                    receipt_key,
                    status,
                    response,
                )
    if control:
        fixture("control-pending", seed)
        event = None
    else:
        event = fixture("stage-projection", seed)
    initial = fixture(inspect, seed)
    require(initial["table_owner"] == initial["namespace_owner"] == OWNER, initial)
    original = inventory(s3, seed)
    marker = json.loads(s3.get_object(Bucket=seed, Key=MARKER)["Body"].read())
    require(marker["minimum"] == {"reader": 1, "writer": 1}, marker)
    if control:
        bindings = [
            row["binding"]
            for row in initial["rows"]
            if row.get("version") == 3
            and row.get("response", {}).get("value", {}).get("id") == catalog_id
        ]
        require(
            any(
                row.get("version") == 2
                and row.get("id") == catalog_id
                and row.get("ownerPrincipalId") == OWNER
                for row in initial["rows"]
            ),
            "missing V2 catalog",
        )
        require(
            initial["projection_owner"] is None,
            "pending control projection already published",
        )
    else:
        bindings = []
        for path in original:
            if "idempotency" in path and path.endswith(".json"):
                obj = json.loads(s3.get_object(Bucket=seed, Key=path)["Body"].read())
                if (
                    obj.get("idempotency_key") == key
                    and obj.get("entity_id") == catalog_id
                ):
                    bindings.append(obj["binding"])
    require(
        len(bindings) == 1
        and bindings[0]["principalId"] == OWNER
        and bindings[0]["scope"] == marker["scope"],
        "missing writer-produced bound receipt",
    )
    if protocols:
        entries = [
            json.loads(s3.get_object(Bucket=seed, Key=k)["Body"].read())
            for k in original
            if "/delta/replay-index/" in k
        ]
        require(
            len(entries) == 1
            and entries[0]["committedVersion"] == 0
            and entries[0]["binding"]["principalId"] == OWNER
            and entries[0]["binding"]["scope"] == marker["scope"],
            "missing bound Delta replay-index entry",
        )
    report = {
        "marker": marker,
        "tier1_projection_event": event,
        "original": original,
        "initial": initial,
        "bindings": bindings,
        "observations": {},
    }
    receipt_path = out / (profile + "-observations.json")

    def save():
        receipt_path.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")

    save()
    for role in roles:
        binary = binroot / ("binary-" + role)
        record = report["observations"][role] = {}
        for case in ("read", "mutate", "replay", "project", *protocols):
            bucket = f"r0-{run}-{role}-{case}"
            s3.create_bucket(Bucket=bucket)
            for path in original:
                s3.copy_object(
                    Bucket=bucket, Key=path, CopySource={"Bucket": seed, "Key": path}
                )
            require(inventory(s3, bucket) == original, "copy differs")
            scoped = {**env, "ARCO_STORAGE_BUCKET": "s3://" + bucket}
            if case == "project" and control:
                process = subprocess.run(
                    [binary / "arco_control_store_worker"],
                    check=False,
                    env=scoped,
                    capture_output=True,
                    text=True,
                    timeout=90,
                )
                result = {"exit": process.returncode, "stderr": process.stderr[-1500:]}
            elif case == "project":
                with service(
                    binary / "arco-compactor",
                    scoped,
                    18081,
                    ("serve", "--port", "18081"),
                ):
                    result = fixture("project", bucket, event)
            else:
                with service(binary / "arco-api", scoped, 18080):
                    if case == "read":
                        status, body = http("GET", TABLE, secret)
                        result = {
                            "status": status,
                            "body": body,
                            "matches_id": body.get("id") == initial["id"],
                        }
                    elif case in protocols:
                        (
                            path,
                            payload,
                            mismatch,
                            receipt_key,
                            original_status,
                            response,
                        ) = protocols[case]
                        status, same = http("POST", path, secret, payload, receipt_key)
                        result = {
                            "same_status": status,
                            "same_body": same,
                            "writer_status": original_status,
                            "writer_body": response,
                            "different_subject": "untested",
                        }
                        if role == "writer" or (
                            role == "reader"
                            and status == 503
                            and "format" in json.dumps(same).lower()
                        ):
                            peer_status, peer = http(
                                "POST",
                                path,
                                secret,
                                payload,
                                receipt_key,
                                "fixture-peer",
                            )
                            mismatch_status, changed = http(
                                "POST", path, secret, mismatch, receipt_key
                            )
                            result.update(
                                different_subject=peer_status,
                                different_error=clean_error(peer),
                                mismatch_status=mismatch_status,
                                mismatch_error=clean_error(changed),
                                errors_match=peer_status == mismatch_status
                                and clean_error(peer) == clean_error(changed),
                            )
                    elif case == "mutate":
                        status, body = http(
                            "PUT", TABLE, secret, {"description": "changed"}
                        )
                        result = {"status": status, "body": body}
                    else:
                        status, same = http("POST", CAT, secret, BODY, key)
                        result = {
                            "same_subject": status,
                            "same_id": same.get("id") == catalog_id,
                            "same_error": clean_error(same) if status >= 400 else None,
                            "different_subject": "untested",
                        }
                        # A tagged control/v1 refusal can be compared for both subjects once
                        # the same immutable V2 state refused independent read and write controls.
                        integrity_refusal = (
                            role == "tagged"
                            and control
                            and status == 503
                            and same.get("code") == "CATALOG_AUTHORITY_CORRUPT"
                            and all(
                                record[operation]["status"] == 503
                                and record[operation]["body"].get("code")
                                == same["code"]
                                for operation in ("read", "mutate")
                            )
                        )
                        if (
                            role == "writer"
                            or integrity_refusal
                            or (
                                role == "reader"
                                and status == 503
                                and same.get("code")
                                == "CATALOG_AUTHORITY_UNSUPPORTED_FORMAT"
                            )
                        ):
                            other_status, other = http(
                                "POST", CAT, secret, BODY, key, "fixture-peer"
                            )
                            control_status, mismatch = http(
                                "POST", CAT, secret, {"name": "different"}, key
                            )
                            result.update(
                                different_subject=other_status,
                                different_error=clean_error(other),
                                control_status=control_status,
                                control_error=clean_error(mismatch),
                                errors_match=(
                                    other_status == control_status
                                    and clean_error(other) == clean_error(mismatch)
                                ),
                                disclosed_id=catalog_id in json.dumps(other),
                            )
            after = inventory(s3, bucket)
            require(after[MARKER] == original[MARKER], "marker changed")
            try:
                result["after"] = fixture(inspect, bucket)
            except subprocess.CalledProcessError as error:
                result["after"] = {"unreadable": True, "exit": error.returncode}
            result["changed_objects"] = sorted(
                k
                for k in after.keys() | original.keys()
                if after.get(k) != original.get(k)
            )
            record[case] = result
            save()
        record["verdicts"] = verdicts(record, initial, control)
        for name in protocols:
            observation = record[name]
            if observation["different_subject"] == "untested":
                outcome = "untested"
            elif (
                observation["same_status"] == observation["different_subject"] == 503
                and observation["errors_match"]
                and clean_error(observation["same_body"])
                == observation["different_error"]
            ):
                outcome = "format refusal before replay"
            else:
                same, original_body = (
                    observation["same_body"],
                    observation["writer_body"],
                )
                error = observation["different_error"]
                error = error.get("error", error)
                ok = (
                    observation["same_status"] == observation["writer_status"]
                    and same == original_body
                    and observation["different_subject"] == 409
                    and error.get("message")
                    == "Idempotency-Key already used with different request body"
                    and observation["errors_match"]
                )
                outcome = "pass" if ok else "fail"
            record["verdicts"][name + "_replay"] = outcome
        save()
        if role == "writer":
            require(
                all(v == "pass" for v in record["verdicts"].values()),
                record["verdicts"],
            )
    require(inventory(s3, seed) == original, "seed changed")


if __name__ == "__main__":
    main(Path(sys.argv[1]).resolve(), Path(sys.argv[2]))
