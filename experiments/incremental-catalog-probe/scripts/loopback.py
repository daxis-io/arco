#!/usr/bin/env python3
"""Verify actual HTTP shape through Arco's S3 adapter, without provider access."""

import argparse
import hashlib
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "scripts/tests"))
from moraine_one_put_loopback import Actor, Fixture  # noqa: E402


def exercise(executable, framed=False):
    fixture = Fixture()
    results = {}

    def phase(command, *args):
        workspace = "combined" if command.startswith("combined-") else "successor" if command.startswith("successor-") else "cached" if command.startswith("cached-") else "records" if command.startswith("commit-") else ("production" if command.startswith("production-") else "indexed")
        actor_command = f"framed-{command}" if framed else command
        with Actor(fixture, executable, command, workspace, actor_command, args) as actor:
            result, rows = actor.collect()
        assert result["status"] == "passed", result
        results[command] = {"result": result["value"], "requests": rows}
        if not command.startswith(("commit-", "cached-", "successor-", "combined-")):
            assert not any(row["method"] == "HEAD" for row in rows), rows
        return result["value"], rows

    phase("initialize")
    pair, rows = phase("pair")
    cold, warm = pair["cold"]["work"], pair["warm"]["work"]
    assert cold["head_reads"] == warm["head_reads"] == 1
    assert cold["range_reads"] == 3 and warm["range_reads"] == 0
    assert [row["method"] for row in rows] == ["GET"] * 4 + ["PUT", "GET", "PUT"], rows
    for row in (rows[4], rows[6]):
        assert row["if_match"] and row["if_none_match"] is None and row["applied"], row
    assert cold["bytes_read"] + warm["bytes_read"] == sum(row["response_bytes"] for row in rows)
    packed, rows = phase("pack")
    assert [row["method"] for row in rows] == ["GET", "PUT", "PUT"], rows
    assert rows[1]["if_none_match"] == "*" and rows[2]["if_match"]
    assert packed["work"]["put_attempts"] == 2
    verified, rows = phase("verify", json.dumps(pair["cold"]["token"]))
    assert verified["duplicate"]["schema"] == pair["cold"]["schema"]
    assert verified["successor"]["token"]["revision"] == 3
    assert sum(row["method"] == "PUT" for row in rows) == 1
    phase("production-initialize")
    actual, rows = phase("production-pair")
    cold, warm = actual["cold"], actual["warm"]
    assert cold["head_reads"] == warm["head_reads"] == 1
    assert cold["put_attempts"] == warm["put_attempts"] == 1
    assert warm["range_reads"] == 0, warm
    assert [row["method"] for row in rows] == ["GET"] * (1 + cold["range_reads"]) + ["PUT", "GET", "PUT"], rows
    assert sum(row["response_bytes"] for row in rows) == cold["bytes_read"] + warm["bytes_read"]
    assert all(row["if_match"] for row in rows if row["method"] == "PUT")
    assert actual["response"]["value"]["ownerPrincipalId"] == "principal-id"
    phase("production-pack")
    _, rows = phase("production-verify", json.dumps(actual["token"]), json.dumps(actual["writes"]))
    assert not any(row["method"] == "PUT" for row in rows)
    phase("commit-initialize")
    complete, rows = phase("commit-pair")
    cold, warm = complete["cold"],complete["warm"]
    assert len(complete["records"]) == 4
    assert warm["range_reads"] == 0
    assert [row["method"] for row in rows] == ["GET","HEAD","GET"] + ["GET"] * cold["range_reads"] + ["PUT","GET","HEAD","GET","PUT"], rows
    assert all(row["if_match"] for row in rows if row["method"] == "PUT")
    assert complete["response"]["value"]["ownerPrincipalId"] == "alice"
    phase("commit-pack")
    verified, rows = phase("commit-verify",json.dumps(complete["token"]),json.dumps(complete["records"]))
    assert verified["replayed"] and verified["exact_four_records"]
    assert not any(row["method"] == "PUT" for row in rows)
    phase("cached-initialize")
    cached, rows = phase("cached-pair")
    cold, warm = cached["cold"], cached["warm"]
    assert warm["range_reads"] == 0
    assert cached["after_pack"]["range_reads"] == 0, cached
    assert cached["after_pack"]["head_reads"] == cached["after_pack"]["put_attempts"] == 1
    assert [row["method"] for row in rows] == ["GET", "HEAD", "GET"] + ["GET"] * cold["range_reads"] + ["PUT", "GET", "PUT", "GET", "PUT", "PUT", "GET", "PUT"], rows
    assert all(row["if_match"] for row in rows if row["method"] == "PUT" and row["path"].endswith("/head.json"))
    phase("cached-pack")
    consolidated, rows = phase("cached-consolidate")
    assert [row["method"] for row in rows] == ["GET", "GET", "GET", "PUT", "PUT"], rows
    assert consolidated["work"]["head_reads"] == 1
    assert consolidated["work"]["range_reads"] == consolidated["work"]["put_attempts"] == 2
    assert rows[-2]["if_none_match"] == "*" and rows[-1]["if_match"]
    checkpointed, rows = phase("cached-checkpoint")
    assert [row["method"] for row in rows] == ["GET", "GET", "PUT", "PUT"], rows
    assert checkpointed["work"]["head_reads"] == checkpointed["work"]["range_reads"] == 1
    assert checkpointed["work"]["put_attempts"] == 2
    assert "/checkpoints/" in rows[-2]["path"] and rows[-2]["if_none_match"] == "*"
    assert rows[-1]["path"].endswith("/head.json") and rows[-1]["if_match"]
    verified, rows = phase("cached-verify", json.dumps(cached["token"]), json.dumps(cached["records"]))
    assert verified["replayed"] and verified["exact_four_records"]
    assert not any(row["method"] == "PUT" for row in rows)
    phase("successor-initialize")
    continued, rows = phase("successor-pair")
    cold, warm = continued["cold"], continued["warm"]
    assert warm["head_reads"] == warm["range_reads"] == 0
    assert warm["put_attempts"] == 1
    assert [r["method"] for r in rows] == ["GET", "HEAD", "GET"] + ["GET"] * cold["range_reads"] + ["PUT", "PUT"], rows
    assert rows[-1]["if_match"] and rows[-1]["applied"]
    phase("successor-pack")
    checked, rows = phase("successor-verify", json.dumps(continued["token"]), json.dumps(continued["records"]))
    assert checked["replayed"] and checked["exact_four_records"]
    assert not any(r["method"] == "PUT" for r in rows)
    phase("combined-initialize")
    filled, _ = phase("combined-fill")
    packed, rows = phase("combined-pack")
    assert [row["method"] for row in rows] == ["GET", "GET", "PUT", "PUT", "PUT"], rows
    assert packed["work"]["head_reads"] == packed["work"]["range_reads"] == 1
    assert packed["work"]["put_attempts"] == 3
    assert "/checkpoints/" in rows[-3]["path"] and "/packs/" in rows[-2]["path"]
    assert rows[-3]["if_none_match"] == rows[-2]["if_none_match"] == "*"
    assert rows[-1]["path"].endswith("/head.json") and rows[-1]["if_match"]
    checked, rows = phase("combined-verify",json.dumps(filled["token"]),json.dumps(filled["records"]),
                          json.dumps(filled["pending_token"]),json.dumps(filled["pending_records"]))
    assert checked["replayed"] and checked["exact_four_records"]
    assert not any(row["method"] == "PUT" for row in rows)
    continued, rows = phase("combined-successor")
    assert continued["maintenance"]["put_attempts"] == 3
    assert continued["work"]["head_reads"] == 0
    assert continued["work"]["range_reads"] == 1
    assert continued["work"]["put_attempts"] == 1
    assert [row["method"] for row in rows[-5:]] == ["PUT", "PUT", "PUT", "GET", "PUT"], rows
    assert "/checkpoints/" in rows[-5]["path"] and "/packs/" in rows[-4]["path"]
    assert rows[-3]["path"].endswith("/head.json") and rows[-3]["applied"]
    assert "/packs/" in rows[-2]["path"] and rows[-2]["response"] == 206
    assert rows[-1]["path"].endswith("/head.json") and rows[-1]["if_match"] and rows[-1]["applied"]
    checked, rows = phase("combined-verify", json.dumps(filled["token"]), json.dumps(filled["records"]),
                          json.dumps(continued["token"]), json.dumps(continued["records"]))
    assert checked["replayed"] and checked["exact_four_records"]
    assert not any(row["method"] == "PUT" for row in rows)
    assert all(row["response"] in (200, 206) for row in fixture.trace)
    return {"adapter": "arco-storage-s3", "backend": "localhost fixture", "provider_qualified": False,
            "head_codec": "framed-v1" if framed else "json",
            "executable_sha256": hashlib.sha256(executable.read_bytes()).hexdigest(), "phases": results}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--executable", type=Path, required=True)
    parser.add_argument("--framed", action="store_true", help="Use the explicit fixture-only HEAD codec")
    args = parser.parse_args()
    print(json.dumps(exercise(args.executable.resolve(), args.framed), indent=2))
