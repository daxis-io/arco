"""Process, concurrency and wire checks against the compiled local owner (requires PyArrow)."""
import base64
from concurrent.futures import ThreadPoolExecutor
import copy
import hashlib
import json
import os
from pathlib import Path
import signal
import subprocess
import tempfile
import time
import unittest

import pyarrow as pa
import pyarrow.parquet as pq


def encode(value):
    return json.dumps(value, separators=(",", ":"), sort_keys=True).encode()


def digest(data):
    return hashlib.sha256(data).hexdigest()


def request(*, cut="a", ttl_ms=60000, rows=3, nullable=False, group_size=4096):
    key = {"scope": "1" * 64, "branch": "2" * 64}
    cut_id = digest(cut.encode())
    publication = dict(key, version=1, cut_sha256=cut_id,
                       expires_ms=time.time_ns() // 1000000 + ttl_ms, tables={})
    objects = {}
    for name, offset in (("orders", 20), ("refunds", 5)):
        output = pa.BufferOutputStream()
        schema = pa.schema([pa.field("amount_cents", pa.int64(), nullable=nullable)])
        data = pa.Table.from_arrays([pa.array(range(offset, offset+rows))], schema=schema)
        pq.write_table(data, output, row_group_size=group_size)
        blob = output.getvalue().to_pybytes()
        publication["tables"][name] = {
            "name": name, "bytes": len(blob), "rows": rows, "sha256": digest(blob),
            "table_id": digest(encode([key["scope"], key["branch"], name])),
            "cut_sha256": cut_id, "schema": "amount_cents:int64:required:v1",
        }
        objects[name] = base64.b64encode(blob).decode()
    return (dict(op="publish", publication=publication, objects=objects),
            dict(key, op="open", publication_sha256=digest(encode(publication))),
            dict(key, op="release"))


class Publication(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.cmd = [os.environ["ARCO_PUBLICATION"], "--root", self.root]

    def run_lines(self, data):
        reply = subprocess.run(self.cmd, input=data, check=True, capture_output=True, timeout=20)
        self.assertEqual(reply.stderr, b"")
        return [json.loads(line) for line in reply.stdout.splitlines()]

    def call(self, payload):
        result, = self.run_lines(encode(payload) + b"\n")
        return result

    def refusal(self, payload, code):
        self.assertEqual(self.call(payload), {"ok": False, "error": code})

    def test_lost_publication_reply_and_exact_reopen(self):
        create, read, release = request()
        self.refusal(read, "NOT_FOUND")
        subprocess.run(self.cmd, input=encode(create), check=True, stdout=subprocess.DEVNULL)
        expected = {"ok": True, "publication": create["publication"], "objects": create["objects"],
                    "publication_sha256": read["publication_sha256"]}
        self.assertEqual(self.call(create), expected)
        self.assertEqual(self.call(read), expected)
        self.refusal(dict(read, publication_sha256="0"*64), "CONFLICT")
        self.refusal(dict(read, scope="0"*64), "NOT_FOUND")
        self.refusal(dict(read, branch="0"*64), "NOT_FOUND")
        self.assertEqual(self.call(release), {"ok": True})
        self.refusal(read, "CONFLICT")
        self.refusal(create, "CONFLICT")
        self.assertEqual(self.call(release), {"ok": True})
        for item in self.root.iterdir():
            self.assertNotIn(create["objects"]["orders"].encode(), item.read_bytes())

    def kill_before_reply(self, payload, read, expected):
        # Fill the response pipe before starting the owner. Even a single byte
        # of its reply cannot reach the host. Wait for independent read-back
        # before terminating the writer, then check the pipe really stayed full.
        reader, writer = os.pipe()
        with os.fdopen(reader, "rb") as source, os.fdopen(writer, "wb") as output:
            os.set_blocking(writer, False)
            padding = 0
            try:
                while True:
                    padding += os.write(writer, b"-" * 4096)
            except BlockingIOError:
                os.set_blocking(writer, True)
            with subprocess.Popen(self.cmd, stdin=subprocess.PIPE, stdout=output) as process:
                output.close()
                try:
                    process.stdin.write(encode(payload) + b"\n")
                    process.stdin.close()
                    deadline = time.monotonic() + 8
                    while self.call(read) != expected:
                        self.assertIsNone(process.poll())
                        self.assertLess(time.monotonic(), deadline)
                        time.sleep(.01)
                    self.assertIsNone(process.poll())
                finally:
                    process.kill()
                    process.wait(timeout=5)
                self.assertEqual(process.returncode, -signal.SIGKILL)
            self.assertEqual(source.read(), b"-" * padding)

    @unittest.skipUnless(os.name == "posix", "requires Unix process signals")
    def test_process_loss_after_publish_and_release_before_any_reply(self):
        create, read, release = request()
        expected = {"ok": True, "publication": create["publication"], "objects": create["objects"],
                    "publication_sha256": read["publication_sha256"]}
        self.kill_before_reply(create, read, expected)
        self.assertEqual(self.call(create), expected)
        self.refusal(request(cut="different")[0], "CONFLICT")
        self.kill_before_reply(release, read, {"ok": False, "error": "CONFLICT"})
        self.assertEqual(self.call(release), {"ok": True})
        self.refusal(create, "CONFLICT")
        self.refusal(read, "CONFLICT")

    def test_abandoned_stage_is_never_selected_and_release_overwrites_it(self):
        create, read, release = request()
        self.assertTrue(self.call(create)["ok"])
        selected, = self.root.glob("*.json")
        stage = selected.with_suffix(".next")
        # Simulate the on-disk cut before the first rename, even with all
        # candidate bytes already present and valid.
        selected.rename(stage)
        self.refusal(read, "NOT_FOUND")
        self.assertEqual(self.call(release), {"ok": True})
        self.assertFalse(stage.exists())
        self.refusal(create, "CONFLICT")
        self.refusal(read, "CONFLICT")

    def test_different_concurrent_publications_select_one_cut(self):
        candidates = [request(cut=str(i)) for i in range(6)]
        with ThreadPoolExecutor(len(candidates)) as pool:
            replies = list(pool.map(self.call, [p for p, _, _ in candidates]))
        winner, = [i for i, reply in enumerate(replies) if reply["ok"]]
        self.assertEqual(self.call(candidates[winner][1]), replies[winner])
        for i, (_, read, _) in enumerate(candidates):
            if i != winner:
                self.assertEqual(replies[i]["error"], "CONFLICT")
                self.refusal(read, "CONFLICT")

    def test_release_absent_fences_late_publish(self):
        create, read, release = request()
        self.assertEqual(self.call(release), {"ok": True})
        self.refusal(create, "CONFLICT")
        self.refusal(read, "CONFLICT")

    def test_release_racing_create_is_terminal(self):
        create, read, release = request()
        with ThreadPoolExecutor(6) as pool:
            replies = list(pool.map(self.call, [create, release] * 3))
        self.assertTrue(all(reply == {"ok": True} for reply in replies[1::2]))
        self.refusal(create, "CONFLICT")
        self.refusal(read, "CONFLICT")

    def test_expired_does_not_reopen_or_accept_a_replacement(self):
        self.refusal(request(ttl_ms=-1)[0], "EXPIRED")
        create, read, release = request(ttl_ms=700)
        self.assertTrue(self.call(create)["ok"])
        time.sleep(0.8)
        self.refusal(read, "EXPIRED")
        self.refusal(request()[0], "EXPIRED")
        self.assertEqual(self.call(release), {"ok": True})

    def test_table_and_cut_substitutions_are_rejected_before_publication(self):
        create, read, _ = request()
        for key, value in [("name", "orders"), ("sha256", "0"*64), ("cut_sha256", "0"*64),
                           ("table_id", "0"*64), ("schema", "other"), ("rows", 4),
                           ("bytes", 512), ("unknown", "x")]:
            bad = copy.deepcopy(create)
            bad["publication"]["tables"]["refunds"][key] = value
            self.refusal(bad, "INTEGRITY")
        self.refusal(request(nullable=True)[0], "INTEGRITY")
        self.refusal(request(group_size=1)[0], "INTEGRITY")
        self.refusal(request(rows=4097)[0], "LIMIT")
        self.refusal(dict(create, objects={"orders": create["objects"]["orders"]}), "INTEGRITY")
        self.refusal(read, "NOT_FOUND")

    def test_storage_corruption_cannot_fall_back_to_current_data(self):
        create, read, _ = request()
        self.assertTrue(self.call(create)["ok"])
        path, = self.root.glob("*.json")
        retained = json.loads(path.read_bytes())
        retained["objects"]["orders"] = retained["objects"]["refunds"]
        path.write_bytes(encode(retained))
        self.refusal(read, "INTEGRITY")
        self.refusal(create, "INTEGRITY")

    def test_structs_are_never_accepted_as_positional_arrays(self):
        create, read, _ = request()
        pub = create["publication"]
        orders = pub["tables"]["orders"]
        fields = ["table_id", "name", "schema", "rows", "bytes", "sha256", "cut_sha256"]
        positional = dict(pub["tables"], orders=[orders[k] for k in fields])
        self.refusal(dict(create, objects=list(create["objects"].values())), "INTEGRITY")
        self.refusal(dict(create, publication=dict(pub, tables=positional)), "INTEGRITY")
        self.refusal(dict(create, publication=dict(pub, tables=list(pub["tables"].values()))),
                     "INTEGRITY")
        fields = ["version", "scope", "branch", "cut_sha256", "expires_ms", "tables"]
        self.refusal(dict(create, publication=[pub[k] for k in fields]), "INTEGRITY")
        self.refusal(read, "NOT_FOUND")

    def test_input_bound_and_closed_shape_preserve_line_framing(self):
        _, read, _ = request()
        huge = b" " * (3 * 1024 * 1024 + 30)
        dup = encode(read).replace(b'"op":"open"', b'"op":"open","op":"release"')
        replies = self.run_lines(b"\n".join((huge, dup, encode(read))))
        self.assertEqual([reply["error"] for reply in replies],
                         ["LIMIT", "INTEGRITY", "NOT_FOUND"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
