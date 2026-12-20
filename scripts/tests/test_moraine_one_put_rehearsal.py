"""Keep the injected read retry comparable across HEAD and native GET probes."""

import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.error import HTTPError
from urllib.request import ProxyHandler, Request, build_opener

from moraine_one_put_rehearsal import rehearsal


class RetryProbeTests(unittest.TestCase):
    def test_missing_get_does_not_consume_the_present_object_retry(self):
        for workspace in (None, "retry"):
            with self.subTest(workspace=workspace):
                self.check_retry(workspace)

    def check_retry(self, workspace):
        with TemporaryDirectory() as directory:
            evidence = Path(directory)
            rows = []
            with rehearsal(evidence, gc_workspace=workspace) as target:
                url = (
                    f"{target.env['AWS_ENDPOINT']}/{target.bucket}/{target.prefix}"
                    "/tenant=moraine/workspace=retry/control/v1/domains/catalog/indexes/qualification-orphan.idx"
                )
                opener = build_opener(ProxyHandler({}))

                def call(method, data=None, headers=None, retry=0):
                    request = Request(
                        url, data=data, headers=headers or {}, method=method
                    )
                    try:
                        with opener.open(request, timeout=5) as response:
                            status = response.status
                            response.read()
                    except HTTPError as error:
                        status = error.code
                        error.read()
                        error.close()
                    rows.append({"method": method, "status": status, "retry": retry})
                    return status

                statuses = [
                    call("GET"),
                    call(
                        "PUT",
                        b"disposable qualification orphan",
                        {"If-None-Match": "*"},
                    ),
                    call("GET"),
                    call("GET", retry=1),
                ]
                if workspace:
                    self.assertEqual(call("DELETE"), 204)
                (evidence / "requests.jsonl").write_text(
                    "".join(json.dumps(row) + "\n" for row in rows)
                )
            self.assertEqual(statuses, [404, 200, 503, 200])


if __name__ == "__main__":
    unittest.main()
