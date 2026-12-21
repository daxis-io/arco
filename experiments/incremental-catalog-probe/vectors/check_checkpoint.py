"""Independent physical-pointer checkpoint codec/commitment vectors."""
import base64
import hashlib
import json
from pathlib import Path

def recompute():
    vectors = []
    for scope in ['tenant=tenant/workspace=workspace', 'tenant=tenant/workspace=foreign']:
        def vector(node):
            wire = json.dumps(node, ensure_ascii=False, separators=(',', ':')).encode()
            framed = b'arco/incremental-catalog-probe/v3'
            for part in [b'checkpoint-node-v1', scope.encode(), wire]:
                framed += len(part).to_bytes(8, 'big') + part
            if 'Leaf' in node:
                rows = node['Leaf']
                level, count, first, last = 0, len(rows), rows[0][0], rows[-1][0]
            else:
                children = [p['page'] for p in node['Branch']]
                level = children[0]['level'] + 1
                count = sum(c['count'] for c in children)
                first, last = children[0]['first'], children[-1]['last']
            reference = dict(digest=hashlib.sha256(framed).hexdigest(), bytes=len(wire),
                             level=level, count=count, first=first, last=last)
            vectors.append(dict(scope=scope, node=node, wire=wire.decode(), reference=reference))
            return reference
        children = []
        offset = 0
        for key, value in [('p/a', b'\x01\xff'), ('r/00000000000000000000', b'token-fixture')]:
            cell = dict(generation=0, expires_at_ms=None, value=base64.b64encode(value).decode())
            reference = vector({'Leaf': [[key, cell]]})
            children.append(dict(page=reference,
                                 path='experiments/indexed-journal-v3/checkpoints/'+'1'*64+'.bin',
                                 offset=offset))
            offset += reference['bytes']
        vector({'Branch': children})
    return vectors

if __name__ == '__main__':
    expected = json.loads((Path(__file__).resolve().parents[3] / 'crates/arco-indexed-state/vectors/checkpoint-v1.json').read_text())
    assert recompute() == expected, 'checkpoint vector mismatch'
    print(f'{len(expected)} independently recomputed checkpoint vectors match')
