"""Build the indexed format v1 vectors without the Rust encoder.

Run without arguments to compare with the checked-in file, or with --write to
replace it. The layout follows docs/spec/indexed-catalog-format-v1.md.
"""

import base64
import hashlib
import json
import pathlib
import struct
import sys
import uuid

SCOPE = "tenant=acme/metastore=main"
ALLOCATION = {"id": "018f0000-0000-7000-8000-000000000001", "incarnation": 1}
NOW = 1766000000000
CRATES = pathlib.Path(__file__).resolve().parents[3] / "crates"
OUTPUT = CRATES / "arco-indexed-state/vectors/format-v1.json"
RECORDS = CRATES / "arco-catalog/vectors/indexed-records-v1.json"


def encode(value):
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False).encode()


def digest(domain, data):
    result = hashlib.sha256(b"arco/indexed/v1")
    for part in (domain.encode(), SCOPE.encode(), data):
        result.update(struct.pack(">Q", len(part)))
        result.update(part)
    return result.hexdigest()


def frame(magic, metadata, payload=b""):
    metadata = encode(metadata)
    return magic + struct.pack(">II", 1, len(metadata)) + metadata + payload


def identifier(number):
    return f"{number:032x}"


def page(node, revision, level, count, first, last):
    data = encode(node)
    return data, {
        "digest": digest("page", data),
        "bytes": len(data),
        "level": level,
        "count": count,
        "revision": revision,
        "first": first,
        "last": last,
    }


def leaf(revision, *cells):
    entries = [
        [
            key,
            {
                "generation": generation,
                "expires_at_ms": expiry,
                "value": base64.b64encode(value).decode(),
            },
        ]
        for key, generation, expiry, value in cells
    ]
    bounds = (cells[0][0], cells[-1][0]) if cells else ("", "")
    return page({"leaf.v1": entries}, revision, 0, len(cells), *bounds)


def root(revision, attempt, catalog, records):
    identity = [ALLOCATION["id"], ALLOCATION["incarnation"], revision, attempt]
    return {
        "revision": revision,
        "commit_id": digest("commit", encode(identity)),
        "committed_at_ms": NOW + revision,
        "catalog": catalog,
        "records": records,
    }


def directory(pages):
    ordered = dict(sorted((digest("page", data), data) for data in pages))
    return {key: len(data) for key, data in ordered.items()}, b"".join(ordered.values())


def pack(number, base, roots, pages):
    lengths, payload = directory(pages)
    first, last = roots[0]["revision"], roots[-1]["revision"]
    index = frame(
        b"ARCOPACK",
        {
            "scope": SCOPE,
            "base": base,
            "first": first,
            "last": last,
            "roots": roots,
            "pages": lengths,
        },
    )
    data = index + payload
    return data, {
        "object": identifier(number),
        "bytes": len(data),
        "digest": digest("pack", data),
        "index_bytes": len(index),
        "index_digest": digest("pack-index", index),
        "first": first,
        "last": last,
    }


def head(sequence, attempt, current, recent, packs, checkpoint, pages, permissions=None):
    lengths, payload = directory(pages)
    return frame(
        b"ARCOHEAD",
        {
            "scope": SCOPE,
            "allocation": ALLOCATION,
            "mode": "direct_head",
            "write": {"sequence": sequence, "attempt": attempt},
            "restore_generation": 0,
            "permissions": permissions,
            "history": {"oldest": 0, "retention_ms": 2592000000},
            "current": current,
            "recent": recent,
            "packs": packs,
            "checkpoint": checkpoint,
            "pages": lengths,
        },
        payload,
    )


def build():
    first_attempt = "000102030405060708090a0b0c0d0e0f"
    empty, empty_ref = leaf(0)
    root0 = root(0, first_attempt, empty_ref, empty_ref)
    genesis = head(1, first_attempt, root0, [root0], [], None, [empty])

    pack0, pack0_ref = pack(0xA0, 1, [root0], [empty])
    rows, rows_ref = leaf(1, ("kv/01", 1, None, b"one"), ("kv/02", 1, NOW, b"\x00\xff"))
    root1 = root(1, identifier(0xB1), rows_ref, empty_ref)
    pack1, pack1_ref = pack(0xA1, 3, [root1], [rows])

    entries = encode({"checkpoint-leaf.v1": [pack0_ref]})
    prefix = frame(b"ARCOCKPT", {"scope": SCOPE, "base": 4})
    pointer = {
        "object": identifier(0xC0),
        "offset": len(prefix),
        "bytes": len(entries),
        "digest": digest("checkpoint-page", entries),
        "level": 0,
        "count": 1,
        "first": 0,
        "last": 0,
    }
    low, low_ref = leaf(2, ("kv/01", 1, None, b"one"))
    high, high_ref = leaf(2, ("kv/03", 2, None, b""))
    branch, branch_ref = page(
        {"branch.v1": [low_ref, high_ref]}, 2, 1, 2, "kv/01", "kv/03"
    )
    root2 = root(2, identifier(0xB2), branch_ref, empty_ref)
    full = head(
        6,
        identifier(0xB2),
        root2,
        [root2],
        [pack1_ref],
        pointer,
        [low, high, branch],
        {"sequence": 9, "event_id": "event-9"},
    )
    return {
        "scope": SCOPE,
        "allocation": ALLOCATION,
        "genesis": genesis.hex(),
        "genesis_sha256": hashlib.sha256(genesis).hexdigest(),
        "genesis_attempt": first_attempt,
        "genesis_time": NOW,
        "head": full.hex(),
        "root0": root0,
        "root1": root1,
        "root2": root2,
        "packs": [
            {"ref": pack0_ref, "base": 1, "roots": [root0], "object": pack0.hex()},
            {"ref": pack1_ref, "base": 3, "roots": [root1], "object": pack1.hex()},
        ],
        "checkpoint": {
            "base": 4,
            "pointer": pointer,
            "object": (prefix + entries).hex(),
        },
    }


def build_records():
    """The example of section 11: one schema create with a key."""
    # The time in the key and in the new IDs is `NOW`, so that the key is admitted.
    key = "019b2dcd-7c00-7000-8000-0000000000aa"
    principal = "alice"
    parent = "018f0000-0000-7000-8000-0000000000c1"
    schema = "019b2dcd-7c00-7000-8000-0000000000d1"
    name_key = b"\x02\x02" + parent.encode() + bytes(2) + b"raw" + bytes(2)
    commit = digest("commit", encode([ALLOCATION["id"], 1, 7, identifier(0xB7)]))
    request = encode(
        {
            "family": "create_schema",
            "input": {"catalog": "sales", "description": 'the "raw" data', "name": "raw"},
        }
    )
    operation = bytearray.fromhex(digest("operation", encode([key, principal]))[:32])
    operation[6] = operation[6] & 0x0F | 0x80
    operation[8] = operation[8] & 0x3F | 0x80
    receipt = {
        "version": 1,
        "key": key,
        "principal": principal,
        "family": "create_schema",
        "request_digest": digest("request", request),
        "commit_id": commit,
        "revision": 7,
        "command": 0,
        "restore_generation": 0,
        "target": f"CATALOG:{parent}",
        "replayable_until_ms": NOW + 86400000,
        "result": {
            "type": "schema.v1",
            "body": {
                "id": schema,
                "catalog": "sales",
                "name": "raw",
                "description": 'the "raw" data',
                "created_at": "2025-12-17T19:33:20+00:00",
                "updated_at": "2025-12-17T19:33:20+00:00",
            },
        },
    }
    audit = {
        "version": 1,
        "commit_id": commit,
        "revision": 7,
        "command": 0,
        "restore_generation": 0,
        "receipt": key,
        "operation_id": str(uuid.UUID(bytes=bytes(operation))),
        "principal": principal,
        "family": "create_schema",
        "request_id": "019b2dcd-7c00-7000-8000-0000000000e1",
        "request_digest": digest("request", request),
        "occurred_at_ms": NOW,
        "identity": "unchecked",
        "permissions": {"sequence": 9, "event_id": "event-9"},
        "decisions": [
            {
                "id": "01KCPWTZ000000000000000000",
                "at_ms": NOW,
                "securable": f"CATALOG:{parent}",
                "privilege": "CREATE_SCHEMA",
                "allow_via": "v2",
                "reason": "requirements_satisfied",
            }
        ],
    }
    guard = {"version": 1, "owner": principal, "state": "active"}
    rows = {
        "name": (f"kv/{name_key.hex()}", {"version": 1, "id": schema}),
        "guard": (f"guard/2/{schema}", guard),
        "receipt": (
            f"receipt/{key.replace('-', '')}/{digest('principal', principal.encode())}",
            receipt,
        ),
        "audit": ("audit/00000000000000000007/00", audit),
    }
    return {
        "scope": SCOPE,
        "request": request.decode(),
        "request_digest": digest("request", request),
        "commit_id": commit,
        "rows": {
            name: {"key": row_key, "value": encode(value).decode()}
            for name, (row_key, value) in rows.items()
        },
    }


def main():
    for output, vectors in ((OUTPUT, build()), (RECORDS, build_records())):
        text = json.dumps(vectors, indent=1) + "\n"
        if sys.argv[1:] == ["--write"]:
            output.write_text(text)
        elif output.read_text() != text:
            raise SystemExit(f"{output.name} differs from the independent encoder")


if __name__ == "__main__":
    main()
