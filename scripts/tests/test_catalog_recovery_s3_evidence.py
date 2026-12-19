import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / ".github" / "scripts"))

from catalog_recovery_s3_evidence import TRANSPORT_CUTS, validate_transport_receipt


class TransportReceiptTests(unittest.TestCase):
    def test_requires_distinct_injected_cuts_and_signing_metadata(self):
        for name, cut in TRANSPORT_CUTS.items():
            applied = name == "transport-applied"
            receipt = {
                "cut": cut,
                "injected": True,
                "sdk_authorization_present": True,
                "if_none_match_present": False,
                "forwarded": applied,
                "precondition_etag_sha256": "a" * 64,
                "request_sha256": "b" * 64,
                "upstream_status": 200 if applied else None,
                "upstream_etag_sha256": "c" * 64 if applied else None,
                "upstream_version_id_sha256": "d" * 64 if applied else None,
            }
            self.assertEqual(validate_transport_receipt(name, receipt), receipt)
            wrong_cut = next(value for value in TRANSPORT_CUTS.values() if value != cut)
            for change in ({"cut": wrong_cut}, {"injected": False},
                           {"sdk_authorization_present": False}, {"if_none_match_present": True},
                           {"extra_metadata": "unexpected"}, {"request_sha256": "unsanitized"}):
                with self.subTest(case=name, change=change), self.assertRaises(SystemExit):
                    validate_transport_receipt(name, receipt | change)
            with self.subTest(case=name, missing="sdk_authorization_present"), self.assertRaises(SystemExit):
                validate_transport_receipt(
                    name, {key: value for key, value in receipt.items() if key != "sdk_authorization_present"},
                )
