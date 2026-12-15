import hashlib
import json
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from catalog_journal_staging import Run


class Target:
    bucket = "test-bucket"
    prefix = "conformance/s3/moraine-one-put-test"
    env = {"AWS_DEFAULT_REGION": "us-east-2"}

    def cli_env(self):
        return {**self.env, "PATH": "/usr/bin"}


class CatalogJournalStagingTimeoutTest(unittest.TestCase):
    def test_timeout_persists_receipt_and_post_timeout_listing(self):
        with tempfile.TemporaryDirectory() as directory:
            evidence = Path(directory)
            run = Run(
                Target(),
                "/private/tmp/catalog-journal-actor",
                evidence,
                actor_sha256="actor-sha",
                source_head="source-head",
                actor_timeout=7,
            )
            timeout = subprocess.TimeoutExpired(
                ["actor", "staging", "workspace", "journal-init"],
                7,
                output=b"partial stdout",
                stderr=b"partial stderr",
            )
            with patch("catalog_journal_staging.subprocess.run", side_effect=timeout):
                with patch(
                    "catalog_journal_staging.aws",
                    return_value={
                        "KeyCount": 1,
                        "IsTruncated": False,
                        "Contents": [{"Key": "journal/head.json"}],
                    },
                ):
                    with self.assertRaisesRegex(RuntimeError, "timed out"):
                        run.call("journal-init", "journal-init")

            receipt = json.loads((evidence / "journal-init.json").read_text())
            self.assertEqual(receipt["exit"], "timeout")
            self.assertEqual(receipt["command"], ["journal-init"])
            self.assertEqual(receipt["timeout_seconds"], 7)
            self.assertEqual(receipt["source_head"], "source-head")
            self.assertEqual(receipt["actor_sha256"], "actor-sha")
            self.assertEqual(
                receipt["stdout_sha256"], hashlib.sha256(b"partial stdout").hexdigest()
            )
            self.assertEqual(
                receipt["stderr_sha256"], hashlib.sha256(b"partial stderr").hexdigest()
            )
            self.assertEqual(receipt["post_timeout_listing"]["key_count"], 1)
            self.assertEqual(
                receipt["post_timeout_listing"]["sample_keys"], ["journal/head.json"]
            )


if __name__ == "__main__":
    unittest.main()
