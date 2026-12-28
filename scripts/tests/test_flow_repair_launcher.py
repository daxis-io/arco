"""Local process limits for the operator timer. The Rust test exercises real HTTP."""
from contextlib import redirect_stdout
from io import StringIO
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] /
                       "crates/arco-flow/examples/operator_owned_worker_pull"))
import repair_and_launch as launcher

ENV = {
    "ARCO_PULL_BEARER": "test-control",
    "ARCO_FLOW_TENANT_ID": "tenant",
    "ARCO_FLOW_WORKSPACE_ID": "workspace",
    "ARCO_FLOW_WORKER_ID": "worker",
    "ARCO_FLOW_WORKER_PULL_SESSION_TOKEN": "test-worker-session",
}


@unittest.skipUnless(os.name == "posix", "absolute local executables")
class Launcher(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.script = Path(directory.name) / "worker"
        self.script.write_text(f"#!{sys.executable}\nimport time\ntime.sleep(20)\n")
        self.script.chmod(0o700)
        self.args = ["repair", "--endpoint", "http://127.0.0.1", "--worker", str(self.script),
                     "--timeout-seconds", "1"]
        self.output = StringIO()

    def run_launcher(self, plan, *, passes=1, env=ENV):
        with (patch.dict(os.environ, env, clear=True),
              patch.object(sys, "argv", self.args + ["--passes", str(passes)]),
              patch.object(launcher, "repair_once", side_effect=plan) as inspect,
              patch.object(launcher.time, "sleep"),
              redirect_stdout(self.output)):
            status = launcher.main()
        self.assertNotIn(ENV["ARCO_PULL_BEARER"], self.output.getvalue())
        self.assertNotIn(ENV["ARCO_FLOW_WORKER_PULL_SESSION_TOKEN"], self.output.getvalue())
        return status, inspect.call_count, [json.loads(line) for line in self.output.getvalue().splitlines()]

    def test_no_process_on_idle_or_unavailable_inspection(self):
        status, inspections, events = self.run_launcher(
            [{"pullSlots": 0}, RuntimeError("unavailable")], passes=2)
        self.assertEqual((status, inspections), (1, 2))
        self.assertEqual([event["event"] for event in events], ["stopped"])

    def test_one_child_and_deadline_across_multiple_busy_inspections(self):
        status, inspections, events = self.run_launcher(
            [{"pullSlots": 8, "observedRevision": "sample"}] * 3, passes=3)
        self.assertEqual((status, inspections), (1, 3))
        self.assertEqual([event["event"] for event in events], ["worker_start", "worker_exit", "stopped"])
        self.assertLess(events[1]["status"], 0)

    def test_control_credential_is_never_used_as_worker_session(self):
        with self.assertRaises(SystemExit):
            self.run_launcher([], env=dict(ENV, ARCO_FLOW_WORKER_PULL_SESSION_TOKEN=ENV["ARCO_PULL_BEARER"]))


if __name__ == "__main__":
    unittest.main()
