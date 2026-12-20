"""Independent physical-frame vectors; no Rust encoder is used to construct them."""
import base64
import copy
import hashlib
import json
import sys
from pathlib import Path

root = Path(__file__).resolve().parents[3] / 'crates/arco-indexed-state/vectors'


def wire(value):
    return json.dumps(value, ensure_ascii=False, separators=(',', ':')).encode()


def commitment(scope, domain, body):
    framed = b'arco/incremental-catalog-probe/v3'
    for part in [domain, scope.encode(), body]:
        framed += len(part).to_bytes(8, 'big') + part
    return hashlib.sha256(framed).hexdigest()


def make(name, rows, inline=True, archive=False):
    scope = 'tenant=tenant/workspace=vector'
    page = wire({'Leaf': rows})
    digest = commitment(scope, b'page', page)
    ref = dict(digest=digest, bytes=len(page), level=0, count=len(rows),
               first=rows[0][0] if rows else '', last=rows[-1][0] if rows else '')
    token = dict(scope=scope, revision=int(archive), logical_id='a' * 64, state=ref)
    head = dict(format='arco-indexed-journal-probe-v4' if archive else 'arco-indexed-journal-probe-v3',
                scope=scope, current=token, recent=[token],
                inline={digest: base64.b64encode(page).decode()} if inline else {}, packs=[])
    if archive:
        head['archive'] = dict(root=dict(page=ref,
            path='experiments/indexed-journal-v3/checkpoints/' + 'b' * 64 + '.bin', offset=0), through=0)
    metadata = dict(head=copy.deepcopy(head), pages={})
    metadata['head']['inline'] = {}
    payload = b''
    for key, text in sorted(head['inline'].items()):
        raw = base64.b64decode(text, validate=True)
        metadata['pages'][key] = dict(offset=len(payload), bytes=len(raw))
        payload += raw
    meta = wire(metadata)
    frame = b'ARCOHF01' + len(meta).to_bytes(4, 'big') + meta + payload
    return dict(name=name, head=head, frame_hex=frame.hex())


cell = dict(generation=0, expires_at_ms=None, value=base64.b64encode(b'\x00\xff').decode())
vectors = [
    make('empty-inline', [], inline=False),
    make('empty-leaf', []),
    make('binary-value', [['k', cell]]),
    make('unicode-key', [['café/λ', cell]]),
    make('tombstone', [['k', dict(generation=0, expires_at_ms=-1, value=None)]]),
    # The archive pointer here is structural input, not a complete stored archive.
    make('v4-envelope', [['k', cell]], archive=True),
]
path = root / 'head-frame-v1.json'
if sys.argv[1:] == ['--write']:
    path.write_text(json.dumps(vectors, ensure_ascii=False, indent=2) + '\n')
else:
    assert not sys.argv[1:]
    assert vectors == json.loads(path.read_text()), 'physical frame vector mismatch'
    print(f'{len(vectors)} independently recomputed physical-frame vectors match')
