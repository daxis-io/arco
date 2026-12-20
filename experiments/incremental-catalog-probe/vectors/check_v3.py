"""Recompute compact vectors independently of the Rust encoder and hasher."""
import base64
import hashlib
import json
from pathlib import Path

root = Path(__file__).resolve().parents[3] / 'crates/arco-indexed-state/vectors'
vectors = json.loads((root / 'page-v1.json').read_text())
for vector in vectors:
    for _, cell in vector['node'].get('Leaf', []):
        if cell['value'] is not None:
            cell['value'] = base64.b64encode(bytes(cell['value'])).decode('ascii')
    wire = json.dumps(vector['node'], ensure_ascii=False, separators=(',', ':')).encode()
    scope = vector['scope'].encode()
    domain = b'page'
    framed = b'arco/incremental-catalog-probe/v3'
    for part in [domain, scope, wire]:
        framed += len(part).to_bytes(8, 'big') + part
    vector['wire'] = wire.decode()
    vector['digest'] = hashlib.sha256(framed).hexdigest()
assert vectors == json.loads((root / 'page-v3.json').read_text()), 'compact vector mismatch'
print(f'{len(vectors)} independently recomputed compact vectors match')
