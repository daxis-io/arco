#!/usr/bin/env python3
"""Run the matched fold driver against the fresh Compose versioned S3 fixture."""

import argparse
from collections import Counter
from hashlib import sha256
from http.client import HTTPConnection
import json
import shutil
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
from urllib.parse import parse_qs, unquote, urlsplit

from fold_cost import INDEXED_HEAD, WORKSPACE_ALIASES, FoldFixture, exercise, git, phases, summary

# The forwarder and independent inventory client share only the public Compose
# fixture credentials. Actor trace never includes signed request headers.
FIXTURE_ENV = {
    "AWS_ACCESS_KEY_ID": "arco-emulator",
    "AWS_SECRET_ACCESS_KEY": "arco-emulator-password",
}
ENDPOINT = "http://127.0.0.1:9000"
BUCKET = "moraine-loopback"


class VersionedFoldFixture(FoldFixture):
    actor_env = FIXTURE_ENV

    def forward(self, actor, row, body, target, headers):
        method, key = row["method"], row["path"]
        root = f"tenant=moraine/workspace={actor.workspace}/"
        parsed = urlsplit(target)
        query = parse_qs(parsed.query, strict_parsing=True)
        assert not parsed.netloc and not parsed.scheme
        listing = bool(query)
        if listing:
            assert method == "GET" and parsed.path.rstrip("/") == f"/{BUCKET}"
            assert query.pop("list-type") == ["2"]
            assert query.pop("prefix") == [root + "experiments/indexed-journal-v3/"], target
            assert not query, query
        else:
            assert unquote(parsed.path) == f"/{BUCKET}/{key}" and key.startswith(root)
            assert all(segment not in {"", ".", ".."} for segment in key.split("/"))
        assert method in {"GET", "HEAD", "PUT"}
        if method == "PUT":
            assert actor.label in {"stock-fold-run", "inline-fold-run", "inline-fold-lose"}
            assert bool(row["if_match"]) != (row["if_none_match"] == "*")

        upstream = HTTPConnection("127.0.0.1", 9000, timeout=10)
        try:
            upstream.request(method, target, body=body if method == "PUT" else None, headers=headers)
            response = upstream.getresponse()
            status = response.status
            data = response.read(8 * 1024**2 + 1)
            assert len(data) <= 8 * 1024**2
            forwarded = {
                name: value
                for name in ("Content-Length", "Content-Type", "Content-Range", "Last-Modified",
                             "ETag", "x-amz-version-id")
                if (value := response.getheader(name)) is not None
            }
        finally:
            upstream.close()
        row.update(storage_status=status, etag=forwarded.get("ETag"),
                   version_id=forwarded.get("x-amz-version-id"), listing=listing)
        if method == "PUT" and status == 200:
            with self.lock:
                # The inherited layout decoder sees only writes MinIO applied.
                self.objects[key] = (body, row["etag"])
                row.update(applied=True, written_etag=row["etag"], body_sha256=sha256(body).hexdigest())
                self.record_selection(key, body, row)
            if actor.label == "inline-fold-lose":
                assert key.endswith(INDEXED_HEAD) and row["if_match"]
                # Reuse the loopback driver's response-loss seam after a real 200.
                return "dropped", {}, b""
        if (method == "GET" and status == 200 and key.endswith(INDEXED_HEAD)
                and actor.label == "inline-fold-reopen"):
            row["body_sha256"] = sha256(data).hexdigest()
        return status, forwarded, data


def aws(*args):
    executable = shutil.which("aws")
    assert executable, "AWS CLI required for loopback version inventory"
    return json.loads(subprocess.check_output(
        [executable, "--endpoint-url", ENDPOINT, "--region", "us-east-1",
         "--no-cli-pager", "--output", "json", "s3api", *args],
        env={**FIXTURE_ENV, "AWS_EC2_METADATA_DISABLED": "true",
             "AWS_CONFIG_FILE": "/dev/null", "AWS_SHARED_CREDENTIALS_FILE": "/dev/null",
             "AWS_RETRY_MODE": "standard", "AWS_MAX_ATTEMPTS": "1"},
        timeout=30,
    ))


def inventory():
    result = aws("list-object-versions", "--bucket", BUCKET, "--no-paginate")
    assert result["IsTruncated"] is False and not result.get("DeleteMarkers")
    return result


def check_versions(trace, listed):
    expected, latest = Counter(), {}
    for row in trace:
        if row["listing"] or row["storage_status"] not in {200, 206}:
            continue
        key, tag, version = row["path"], row["etag"], row["version_id"]
        assert tag and version and version != "null", row
        if row["applied"]:
            assert row["storage_status"] == 200
            if row["if_match"]:
                assert row["if_match"] == latest[key][0], row
            else:
                assert key not in latest and row["if_none_match"] == "*", row
            latest[key] = tag, version, row["bytes"]
            expected[(key, *latest[key])] += 1
            assert expected[(key, *latest[key])] == 1, row
        else:
            assert row["method"] in {"GET", "HEAD"} and (tag, version) == latest[key][:2], row
    assert expected == Counter(
        (entry["Key"], entry["ETag"], entry["VersionId"], entry["Size"])
        for entry in listed
    )
    current = [entry for entry in listed if entry["IsLatest"]]
    assert len(current) == len(latest)
    assert latest == {
        entry["Key"]: (entry["ETag"], entry["VersionId"], entry["Size"])
        for entry in current
    }


def check_reopened_head(rows, cas):
    reads = [row for row in rows if row["method"] == "GET" and row["path"] == cas["path"]]
    assert reads, "reopen must read the current indexed HEAD"
    for row in reads:
        assert row["response"] == 200 and row["range"] is None, row
        for field in ("etag", "version_id", "body_sha256"):
            assert row[field] == cas[field], (field, row)


def run(executable, source):
    fixture = VersionedFoldFixture()
    assert aws("get-bucket-versioning", "--bucket", BUCKET)["Status"] == "Enabled"
    before = inventory()
    assert not before.get("Versions")
    pair = exercise(executable, source, ("stock", "inline"), fixture)
    pair["totals"] = {arm: summary(samples) for arm, samples in pair["arms"].items()}
    historical_pin = [
        sample["result"]["token"] for sample in pair["arms"]["inline"]
        if sample["phase"] == "foreground"
    ][-1]
    head_path = f"tenant=moraine/workspace={WORKSPACE_ALIASES['inline']}{INDEXED_HEAD}"
    terminal_head = json.loads(fixture.objects[head_path][0])
    assert terminal_head["archive"]["through"] == 10
    assert historical_pin == terminal_head["current"] and historical_pin["revision"] == 16
    pre_fault = inventory()
    check_versions(fixture.trace, pre_fault["Versions"])
    lost, = phases(fixture, executable, source, "inline", "fold-lose")
    writes = [row for row in lost["requests"] if row["method"] == "PUT"]
    cas, = writes
    assert cas["path"] == head_path and cas["response"] == "dropped" and cas["applied"]
    head, _ = fixture.objects[head_path]
    with TemporaryDirectory() as scratch:
        path = Path(scratch) / "head.json"
        exact = aws("get-object", "--bucket", BUCKET, "--key", head_path,
                    "--version-id", cas["version_id"], str(path))
        assert exact["VersionId"] == cas["version_id"] and exact["ETag"] == cas["etag"]
        explicit_read = {"version_id": exact["VersionId"], "etag": exact["ETag"],
                         "body_sha256": sha256(path.read_bytes()).hexdigest()}
        assert explicit_read["body_sha256"] == cas["body_sha256"]
    applied_head = json.loads(head)
    assert applied_head["archive"] == terminal_head["archive"]
    applied = applied_head["current"]
    assert applied["revision"] == 17

    plan = {**lost["result"], "token": applied, "historical_pin": historical_pin}
    reopen, advisory = phases(fixture, executable, source, "inline", "fold-reopen",
                              json.dumps(plan, separators=(",", ":")))
    assert fixture.actors["inline-fold-lose"]["pid"] != fixture.actors["inline-fold-reopen"]["pid"]
    assert reopen["result"]["adapter_version"] == {"e_tag": cas["etag"], "version": cas["version_id"]}
    check_reopened_head(reopen["requests"], cas)
    assert reopen["result"]["packs"] == pair["terminal_layout"]["inline"]["packs"]
    assert all(row["method"] in {"GET", "HEAD"} for sample in (reopen, advisory)
               for row in sample["requests"])
    after = inventory()
    check_versions(fixture.trace, after["Versions"])
    assert len(after["Versions"]) == len(pre_fault["Versions"]) + 1
    listing, = [row for row in advisory["requests"] if row["listing"]]
    assert listing["storage_status"] == 200 and listing["response_bytes"] > 0
    assert advisory["result"]["refusal"] == "InventoryIncomplete"
    assert advisory["result"]["reclaimable_advisory"] == []
    advisory["fixture_selection"] = {
        "current_revision": applied["revision"], "fixture_pin_revision": historical_pin["revision"],
        "archived_through": applied_head["archive"]["through"],
    }

    return {"protocol": "fold-cost-versioned-v2", "transport": "versioned Compose loopback S3",
            "bucket_versioning": "Enabled", "matched": pair, "lost_cas": lost,
            "explicit_version_get": explicit_read, "reopen": reopen, "advisory": advisory,
            "actors": fixture.actors,
            "inventory_before": before, "inventory_before_fault": pre_fault, "inventory_after": after}


def main():
    if not __debug__:
        raise SystemExit("qualification requires Python assertions enabled")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--executable", type=lambda path: Path(path).resolve(strict=True), required=True)
    args = parser.parse_args()
    assert not git("status", "--porcelain", "--untracked-files=no"), "dirty tracked checkout"
    source = git("rev-parse", "HEAD").decode().strip()
    tree = git("rev-parse", "HEAD^{tree}").decode().strip()
    binary = sha256(args.executable.read_bytes()).hexdigest()
    result = run(args.executable, source)
    assert sha256(args.executable.read_bytes()).hexdigest() == binary
    assert git("rev-parse", "HEAD").decode().strip() == source
    assert not git("status", "--porcelain", "--untracked-files=no"), "tracked checkout changed"
    print(json.dumps(dict(result, status="passed", source_sha=source, source_tree=tree,
                          binary_sha256=binary), separators=(",", ":")))


if __name__ == "__main__":
    main()
