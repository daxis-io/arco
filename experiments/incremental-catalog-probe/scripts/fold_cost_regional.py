"""Verify an already captured Catalog regional receipt against a local run plan."""

import argparse
import base64
import json
import re
from hashlib import sha256
from pathlib import Path

from fold_cost import (
    INDEXED_HEAD,
    STOCK_HEAD,
    WORKSPACE_ALIASES,
    check_matched_responses,
)
from fold_cost_versioned import check_reopened_head, check_versions

PROTOCOL = "fold-cost-regional-v1"
ARMS = ("stock", "inline")
READBACK = [
    "exact-read",
    "replay",
    "exact-read",
    "replay",
    "changed-digest",
    "changed-caller",
]
# Phase order follows examples/support/fold_cost.rs::run.
WORKLOAD = {
    "stock": ["activation"] + ["foreground"] * 16 + ["stock-consolidation"],
    "inline": ["activation"]
    + ["foreground", "foreground", "pack"] * 4
    + ["foreground", "foreground", "consolidation", "pack"] * 3
    + ["foreground", "foreground", "checkpoint", "pack", "terminal-checkpoint"],
}


def digest(value, size=64):
    assert re.fullmatch(rf"[0-9a-f]{{{size}}}", value), "invalid digest"
    return value


def inventory(snapshot, identity, prefix, after, before):
    assert snapshot["principal"] == identity["inventory_principal"], "inventory principal"
    assert snapshot["versioning"] == "Enabled", "bucket versioning"
    captured = snapshot["captured_ns"]
    assert type(captured) is int and after <= captured <= before, "inventory capture order"
    page = snapshot["page"]
    assert (page["Name"], page["Prefix"]) == (identity["bucket"], prefix), "inventory scope"
    assert page["IsTruncated"] is False and page["MaxKeys"] == 1000, "truncated or bounded listing"
    for field in (
        "KeyMarker",
        "VersionIdMarker",
        "NextKeyMarker",
        "NextVersionIdMarker",
        "Delimiter",
    ):
        assert page[field] == "", f"partial listing: {field}"
    assert page["CommonPrefixes"] == [] and page["DeleteMarkers"] == [], "prefixes or markers"
    versions = page["Versions"]
    assert isinstance(versions, list) and len(versions) <= 1000
    seen = set()
    for row in versions:
        key, version = row["Key"], row["VersionId"]
        assert key.startswith(prefix) and version not in {"", "null"} and isinstance(version, str)
        assert isinstance(row["ETag"], str) and row["ETag"]
        assert type(row["Size"]) is int and row["Size"] >= 0 and type(row["IsLatest"]) is bool
        assert (key, version) not in seen, "duplicate version identity"
        seen.add((key, version))
    return versions


def requests(samples, prefix, role, actor, *, read_only=False, lost=False):
    trace = []
    for sample in samples:
        assert sample["requests"], "missing request evidence"
        for row in sample["requests"]:
            method, key = row["method"], row["path"]
            assert row["phase"] == role and row["listing"] is False, "unexpected request origin"
            assert row["invocation"] == actor["invocation"], "request invocation mismatch"
            assert key.startswith(prefix) and all(p not in {"", ".", ".."} for p in key.split("/"))
            assert method in ({"GET", "HEAD"} if read_only else {"GET", "HEAD", "PUT"}), "mutation attempt"
            assert type(row["storage_status"]) is int and 100 <= row["storage_status"] <= 599, (
                "missing or invalid storage response"
            )
            assert type(row["applied"]) is bool
            if 200 <= row["storage_status"] < 300:
                assert row["storage_status"] in ({200} if method == "PUT" else {200, 206})
            assert row["applied"] == (method == "PUT" and row["storage_status"] == 200)
            if method == "PUT":
                assert type(row["bytes"]) is int and row["bytes"] > 0
                assert (bool(row["if_match"]) and row["if_none_match"] is None) or (
                    row["if_match"] is None and row["if_none_match"] == "*"
                ), "missing or mixed write preconditions"
            assert row["response"] == row["storage_status"] or (
                lost and method == "PUT" and row["storage_status"] == 200 and row["response"] == "dropped"
            ), "unexpected response disposition"
            trace.append(row)
        assert type(sample["attempt_end"]) is int and sample["attempt_end"] == len(trace), (
            "partial request trace"
        )
    return trace


def check_head_workload(run, arm, head):
    assert [sample["phase"] for sample in run] == WORKLOAD[arm], "workload phase order"
    previous = None
    for sample in run:
        writes = [row for row in sample["requests"] if row["method"] == "PUT"]
        head_writes = [row for row in writes if row["path"] == head]
        assert len(head_writes) == 1, "expected one HEAD PUT attempt per workload phase"
        cas = head_writes[0]
        assert cas["applied"] is True and cas["storage_status"] == cas["response"] == 200, (
            "HEAD write must be acknowledged"
        )
        if previous is None:
            assert cas["if_match"] is None and cas["if_none_match"] == "*", "seed HEAD must be create-only"
        else:
            assert cas["if_match"] == previous["etag"] and cas["if_none_match"] is None, (
                "HEAD If-Match must use the preceding acknowledgement"
            )
            if arm == "inline":
                assert len(writes) == (1 if sample["phase"] == "foreground" else 2)
        assert isinstance(cas["etag"], str) and cas["etag"], "missing acknowledged HEAD ETag"
        previous = cas
    assert previous is not None
    return previous


def check_arm(samples, arm, prefix, actors):
    run, readback = samples[: -len(READBACK)], samples[-len(READBACK) :]
    assert [sample["phase"] for sample in readback] == READBACK
    assert [json.dumps(sample["result"]) for sample in readback] == [
        "0",
        "0",
        "1",
        "1",
        "true",
        "true",
    ]
    head = prefix.rstrip("/") + (STOCK_HEAD if arm == "stock" else INDEXED_HEAD)
    terminal = check_head_workload(run, arm, head)
    run_role, verify_role = f"{arm}-fold-run", f"{arm}-fold-verify"
    trace = requests(run, prefix, run_role, actors[run_role]) + requests(
        readback, prefix, verify_role, actors[verify_role], read_only=True
    )
    return trace, terminal


def record_values(rows):
    keys = ("kv/01", "kv/02", "kv/03", "outbox/")
    assert len(rows) == len(keys) and all(
        sum(key.startswith(prefix) for key, _ in rows) == 1 for prefix in keys
    ), "expected four distinct record kinds"
    values = {}
    for key, value in rows:
        assert isinstance(value, list) and all(type(byte) is int for byte in value)
        values[key] = bytes(value)
    return values


def check_fault_boundary(rows, terminal):
    writes = [row for row in rows if row["method"] == "PUT"]
    assert len(writes) == 1, "expected exactly one fault PUT attempt"
    cas = writes[0]
    assert cas is rows[-1], "dropped CAS must end the fault actor trace"
    assert cas["path"] == terminal["path"], "fault CAS must target the terminal HEAD key"
    assert cas["if_match"] == terminal["etag"] and cas["if_none_match"] is None, (
        "fault If-Match must use the terminal HEAD acknowledgement"
    )
    assert cas["response"] == "dropped" and cas["storage_status"] == 200 and cas["applied"] is True, (
        "fault CAS must be storage-acknowledged with delivery dropped"
    )
    return cas


def check_recovery(pair, identity, prefix, trace, terminal, before_fault):
    lost, reopen = pair["lost_cas"], pair["reopen"]
    assert lost["phase"] == "lost-cas" and reopen["phase"] == "reopened-receipt"
    lose_role, replay_role = "inline-fold-lose", "inline-fold-reopen"
    lose, replay = (pair["actors"][role] for role in (lose_role, replay_role))
    lost_rows = requests([lost], prefix, lose_role, lose, lost=True)
    reopen_rows = requests([reopen], prefix, replay_role, replay, read_only=True)
    cas = check_fault_boundary(lost_rows, terminal)
    head_path = terminal["path"]
    assert lost["result"]["outcome"] == "Ambiguous", "actor did not observe response loss"

    head = base64.b64decode(lost["head_body_base64"], validate=True)
    assert len(head) == cas["bytes"] and sha256(head).hexdigest() == cas["body_sha256"]
    token = json.loads(head, object_pairs_hook=unique_object)["current"]
    result = reopen["result"]
    assert result["duplicate"] is True and result["token"] == token and token["revision"] == 17
    assert result["adapter_version"] == {
        "e_tag": cas["etag"],
        "version": cas["version_id"],
    }
    check_reopened_head(reopen_rows, cas)
    current = [row for row in reopen_rows if row["method"] == "GET" and row["path"] == head_path]
    assert all(row["requested_version_id"] is None and row["response_bytes"] == len(head) for row in current)
    exact = pair["explicit_version_get"]
    captured = exact["captured_ns"]
    assert type(captured) is int and lose["finished_ns"] <= captured <= replay["started_ns"]
    assert exact["principal"] == identity["inventory_principal"]
    assert exact["bucket"] == identity["bucket"]
    assert exact["requested_version_id"] == cas["version_id"] and exact["response_bytes"] == len(head)
    check_reopened_head([exact], cas)
    assert exact["listing"] is False and exact["storage_status"] == 200, "independent GET response"

    original = lost["result"]
    response = original["response"]
    assert response["kind"] == "schema" and response["value"]["name"] == "n16"
    assert response["value"]["id"] == "schema-16" and response["value"]["ownerPrincipalId"] == "alice"
    assert json.dumps(result["response"], sort_keys=True) == json.dumps(response, sort_keys=True), (
        "replay response changed"
    )
    records = record_values([(key, value) for key, value, _expiry in original["records"]])
    assert record_values(result["records"]) == records, "replay record values changed"
    (receipt,) = [
        json.loads(value, object_pairs_hook=unique_object)
        for key, value in records.items()
        if key.startswith("kv/03")
    ]
    request = original["request"]
    assert (
        request
        == result["request"]
        == {
            "operation": "create_schema",
            "principal": "alice",
            "idempotency_key": "n16",
            "digest": digest(receipt["requestDigest"]),
        }
    )
    assert receipt["response"] == response and receipt["operationFamily"] == request["operation"]
    binding = receipt["binding"]
    assert (
        binding["principalId"],
        binding["operationFamily"],
        binding["requestDigest"],
    ) == (request["principal"], request["operation"], request["digest"])
    assert token["scope"] == "tenant=moraine/workspace=fold-index"
    assert binding["scope"] == {
        "tenantId": "moraine",
        "root": {"kind": "workspace", "workspaceId": WORKSPACE_ALIASES["inline"]},
    }, "stored receipt scope differs from the inline actor scope"
    assert receipt["logicalSequence"] == token["revision"]
    assert receipt["authorityManifestId"] == token["logical_id"]

    snapshots = pair["inventory"]["inline"]
    after_fault = inventory(
        snapshots["after_fault"],
        identity,
        prefix,
        lose["finished_ns"],
        replay["started_ns"],
    )
    after_replay = inventory(snapshots["after_replay"], identity, prefix, replay["finished_ns"], float("inf"))
    check_versions(trace + lost_rows, after_fault)
    assert len(after_fault) == len(before_fault) + 1, "fault must add exactly one version"
    assert sorted(after_fault, key=version_key) == sorted(after_replay, key=version_key), (
        "owner version inventory changed across replay"
    )
    check_versions(trace + lost_rows + reopen_rows, after_replay)


def version_key(entry):
    return entry["Key"], entry["VersionId"]


def verify(receipt, plan):
    """Check receipt consistency. The caller supplies independently pinned run identity."""
    if not __debug__:
        raise RuntimeError("verification requires Python assertions enabled")
    assert receipt["protocol"] == PROTOCOL, "unsupported receipt protocol"
    identity = receipt["identity"]
    assert identity == plan["identity"], "run identity differs from plan"
    assert identity["evidence_kind"] in {"synthetic", "regional-aws"}
    for name in ("source_sha", "source_tree"):
        digest(identity[name], 40)
    digest(identity["binary_sha256"])
    for name in (
        "region",
        "bucket",
        "bucket_owner",
        "allocation",
        "writer_principal",
        "inventory_principal",
    ):
        assert isinstance(identity[name], str) and identity[name].strip()
    assert identity["writer_principal"] != identity["inventory_principal"], "independent inventory principal"
    root = identity["allocation_prefix"]
    assert re.fullmatch(r"(?:[A-Za-z0-9_-]+/)+", root), "allocation prefix"

    pairs = receipt["pairs"]
    assert len(pairs) >= 2 and len(pairs) % 2 == 0 and len(pairs) == len(plan["pairs"])
    seen_prefixes, seen_invocations = set(), set()
    seed, finished = None, 0
    for index, (pair, planned) in enumerate(zip(pairs, plan["pairs"], strict=True)):
        order = list(ARMS if index % 2 == 0 else reversed(ARMS))
        assert pair["order"] == planned["order"] == order, "arm order must alternate"
        prefixes = pair["prefixes"]
        assert prefixes == planned["prefixes"] and set(prefixes) == set(ARMS), "unplanned prefixes"
        for arm in ARMS:
            prefix = prefixes[arm]
            leaf = f"/tenant=moraine/workspace={WORKSPACE_ALIASES[arm]}/"
            assert prefix.startswith(root) and prefix.endswith(leaf)
            assert re.fullmatch(r"[A-Za-z0-9_-]+", prefix[len(root) : -len(leaf)])
            assert prefix not in seen_prefixes, "prefix reused"
            seen_prefixes.add(prefix)

        roles = [f"{arm}-fold-{command}" for arm in order for command in ("run", "verify")]
        roles += ["inline-fold-lose", "inline-fold-reopen"]
        assert set(pair["actors"]) == set(roles)
        for role in roles:
            actor = pair["actors"][role]
            start, end = actor["started_ns"], actor["finished_ns"]
            assert type(start) is type(end) is int and finished <= start < end, "actor execution order"
            finished = end
            invocation = actor["invocation"]
            assert isinstance(invocation, str) and invocation.strip() and invocation not in seen_invocations
            seen_invocations.add(invocation)
            for field in (
                "source_sha",
                "source_tree",
                "binary_sha256",
                "writer_principal",
            ):
                assert actor[field] == identity[field], f"actor {field} mismatch"

        assert set(pair["arms"]) == set(pair["inventory"]) == set(ARMS)
        pair_seed = digest(check_matched_responses(pair["arms"]))
        assert seed is None or pair_seed == seed, "seed changed between pairs"
        seed = pair_seed
        for arm, next_role in zip(order, (f"{order[1]}-fold-run", "inline-fold-lose"), strict=True):
            prefix, snapshots = prefixes[arm], pair["inventory"][arm]
            run, readback, following = (
                pair["actors"][role] for role in (f"{arm}-fold-run", f"{arm}-fold-verify", next_role)
            )
            assert not inventory(snapshots["before"], identity, prefix, 0, run["started_ns"]), (
                "prefix was not empty"
            )
            trace, terminal = check_arm(pair["arms"][arm], arm, prefix, pair["actors"])
            after_workload = inventory(
                snapshots["after_workload"],
                identity,
                prefix,
                readback["finished_ns"],
                following["started_ns"],
            )
            check_versions(trace, after_workload)
            if arm == "inline":
                check_recovery(pair, identity, prefix, trace, terminal, after_workload)
        finished = pair["inventory"]["inline"]["after_replay"]["captured_ns"]
    return identity["evidence_kind"]


def unique_object(items):
    result = dict(items)
    assert len(result) == len(items), "duplicate JSON field"
    return result


def main():
    if not __debug__:
        raise SystemExit("verification requires Python assertions enabled")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--plan", type=Path, required=True)
    parser.add_argument("receipt", type=Path)
    args = parser.parse_args()
    try:
        kind = verify(
            *(
                json.loads(path.read_bytes(), object_pairs_hook=unique_object)
                for path in (args.receipt, args.plan)
            )
        )
    except (
        AssertionError,
        KeyError,
        TypeError,
        ValueError,
        AttributeError,
        IndexError,
        OSError,
    ) as exc:
        parser.exit(1, f"Invalid regional receipt or plan: {exc or type(exc).__name__}\n")
    print(f"Offline receipt checks passed ({kind})")


if __name__ == "__main__":
    main()
