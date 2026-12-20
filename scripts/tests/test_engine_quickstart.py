"""Exercise the actual workflow build command without Docker or downloads."""

import os
from pathlib import Path
import subprocess
import tempfile
import unittest


class EngineBuildRetryTests(unittest.TestCase):
    def run_build(self, engine, failures):
        root = Path(__file__).resolve().parents[2]
        workflow = (root / ".github/workflows/engine-quickstart.yml").read_text()
        command = 'case "$ENGINE" in' + workflow.split('case "$ENGINE" in', 1)[1].split("esac", 1)[0] + "esac"
        with tempfile.TemporaryDirectory() as directory:
            directory = Path(directory)
            docker = directory / "docker"
            docker.write_text(
                '#!/bin/sh\nn=0\n'
                'if [ -f "$CALLS" ]; then read -r n < "$CALLS"; fi\n'
                'n=$((n+1))\nprintf "%s\\n" "$n" > "$CALLS"\n'
                '[ "$n" -gt "$FAILURES" ]\n'
            )
            sleep = directory / "sleep"
            sleep.write_text("#!/bin/sh\nexit 0\n")
            for executable in (docker, sleep):
                executable.chmod(0o755)
            calls = directory / "calls"
            result = subprocess.run(
                ["bash", "-e", "-c", command], capture_output=True, text=True,
                env={**os.environ, "PATH": f"{directory}:{os.environ['PATH']}",
                     "ENGINE": engine, "FAILURES": str(failures), "CALLS": str(calls)},
            )
            return result.returncode, int(calls.read_text())

    def test_success_is_not_repeated(self):
        self.assertEqual(self.run_build("spark", 0), (0, 1))

    def test_transient_failures_retry(self):
        self.assertEqual(self.run_build("spark", 2), (0, 3))

    def test_persistent_failure_stops_after_three_attempts(self):
        code, calls = self.run_build("spark", 3)
        self.assertNotEqual(code, 0)
        self.assertEqual(calls, 3)

    def test_other_engines_keep_their_failure(self):
        for engine in ("pyiceberg", "trino"):
            with self.subTest(engine=engine):
                self.assertEqual(self.run_build(engine, 1), (1, 1))
