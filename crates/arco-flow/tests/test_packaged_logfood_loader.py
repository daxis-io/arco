"""Regression: pinned helper loading never executes bytecode cached beside the checked source.

Run with: python3 -m unittest -v crates/arco-flow/tests/test_packaged_logfood_loader.py
"""

from __future__ import annotations

import hashlib
import importlib.util
import marshal
import struct
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import packaged_logfood_launcher as launcher  # noqa: E402

CHECKED = b"MARK = 'checked-source'\n"
CACHED = b"MARK = 'cached-bytecode'\n"


def write_adjacent_pyc(source_path: Path, cached_source: bytes) -> Path:
    """Write a bytecode cache whose header matches the checked source but whose code differs."""
    stat = source_path.stat()
    code = compile(cached_source, str(source_path), "exec", dont_inherit=True)
    header = importlib.util.MAGIC_NUMBER + struct.pack(
        "<III", 0, int(stat.st_mtime) & 0xFFFFFFFF, stat.st_size & 0xFFFFFFFF)
    cache = Path(importlib.util.cache_from_source(str(source_path)))
    cache.parent.mkdir(parents=True, exist_ok=True)
    cache.write_bytes(header + marshal.dumps(code))
    return cache


class PinnedLoaderRegression(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.names: list[str] = []

    def tearDown(self) -> None:
        for name in self.names:
            sys.modules.pop(name, None)
        self._tmp.cleanup()

    def helper(self, name: str, source: bytes) -> Path:
        path = self.root / f"{name}.py"
        path.write_bytes(source)
        self.names.append(name)
        return path

    def test_adjacent_valid_pyc_is_the_trap_under_ordinary_import(self) -> None:
        # Precondition: the ordinary importer really executes the cached code, so the regression is real.
        path = self.helper("trap_probe", CHECKED)
        write_adjacent_pyc(path, CACHED)
        spec = importlib.util.spec_from_file_location("trap_probe", path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        self.assertEqual(module.MARK, "cached-bytecode")

    def test_pinned_loader_executes_checked_source_despite_valid_adjacent_pyc(self) -> None:
        path = self.helper("loader_source", CHECKED)
        write_adjacent_pyc(path, CACHED)
        digest = hashlib.sha256(CHECKED).hexdigest()
        module = launcher.load_pinned_module("loader_source", path, digest)
        self.assertEqual(module.MARK, "checked-source")
        self.assertEqual(Path(module.__file__).resolve(), path.resolve())

    def test_digest_mismatch_refuses_and_runs_nothing(self) -> None:
        path = self.helper("mismatch_source", CHECKED)
        write_adjacent_pyc(path, CACHED)
        wrong = hashlib.sha256(b"different pinned bytes\n").hexdigest()
        with self.assertRaises(launcher.ProofRefusal) as caught:
            launcher.load_pinned_module("mismatch_source", path, wrong)
        self.assertIn("source digest mismatch", str(caught.exception))
        self.assertNotIn("mismatch_source", sys.modules)

    def test_source_changed_after_digest_check_is_not_what_runs(self) -> None:
        # The digest is taken from the bytes that are compiled, so a source edited on disk
        # to a different content cannot pass with the old digest.
        path = self.helper("edited_source", CHECKED)
        digest = hashlib.sha256(CHECKED).hexdigest()
        path.write_bytes(b"MARK = 'edited-source'\n")
        with self.assertRaises(launcher.ProofRefusal):
            launcher.load_pinned_module("edited_source", path, digest)


if __name__ == "__main__":
    unittest.main()
