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

SCOPE = "tenant=acme/metastore=main"
ALLOCATION = {"id": "018f0000-0000-7000-8000-000000000001", "incarnation": 1}
NOW = 1766000000000
OUTPUT = (
    pathlib.Path(__file__).resolve().parents[3]
    / "crates/arco-indexed-state/vectors/format-v1.json"
)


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


def main():
    text = json.dumps(build(), indent=1) + "\n"
    if sys.argv[1:] == ["--write"]:
        OUTPUT.write_text(text)
    elif OUTPUT.read_text() != text:
        raise SystemExit("format v1 vectors differ from the independent encoder")


if __name__ == "__main__":
    main()
