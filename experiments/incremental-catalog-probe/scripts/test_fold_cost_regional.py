"""Synthetic receipt checks with network and subprocess access blocked."""

import base64
import json
from contextlib import redirect_stdout
from copy import deepcopy
from hashlib import sha256
from io import StringIO
from typing import Any
from unittest import TestCase
from unittest.mock import patch

from fold_cost import INDEXED_HEAD, STOCK_HEAD, WORKSPACE_ALIASES
from fold_cost_regional import PROTOCOL, main, verify


def synthetic_receipt():
    build = dict(
        source_sha="a" * 40,
        source_tree="b" * 40,
        binary_sha256="c" * 64,
        writer_principal="writer-session",
    )
    identity = dict(
        build,
        evidence_kind="synthetic",
        region="test-region",
        bucket="test-bucket",
        bucket_owner="bucket-owner",
        allocation="test-run",
        allocation_prefix="reserved/",
        inventory_principal="owner-session",
    )
    pairs = []
    clock = 0

    def actor(pair, trial, role):
        nonlocal clock
        pair["actors"][role] = dict(
            build,
            invocation=f"{trial}-{role}",
            started_ns=clock + 1,
            finished_ns=clock + 2,
        )
        clock += 2

    def snapshot(prefix, versions):
        return dict(
            principal=identity["inventory_principal"],
            versioning="Enabled",
            captured_ns=clock,
            page=dict(
                Name=identity["bucket"],
                Prefix=prefix,
                MaxKeys=1000,
                IsTruncated=False,
                KeyMarker="",
                VersionIdMarker="",
                NextKeyMarker="",
                NextVersionIdMarker="",
                Delimiter="",
                CommonPrefixes=[],
                DeleteMarkers=[],
                Versions=deepcopy(versions),
            ),
        )

    def put(path, phase, number, prior=None, size=4, response=200):
        return dict(
            path=path,
            phase=phase,
            method="PUT",
            listing=False,
            applied=True,
            bytes=size,
            storage_status=200,
            response=response,
            etag=f'"{number}"',
            version_id=f"v{number}",
            if_match=prior,
            if_none_match=None if prior else "*",
        )

    def record(versions, row):
        for entry in versions:
            if entry["Key"] == row["path"]:
                entry["IsLatest"] = False
        versions.append(
            dict(
                Key=row["path"],
                ETag=row["etag"],
                VersionId=row["version_id"],
                Size=row["bytes"],
                IsLatest=True,
            )
        )

    def read(row, phase):
        return dict(
            row,
            phase=phase,
            method="GET",
            applied=False,
            response=200,
            bytes=0,
            range=None,
            requested_version_id=None,
        )

    for trial, order in enumerate((["stock", "inline"], ["inline", "stock"])):
        prefixes = {
            arm: f"reserved/{trial}/tenant=moraine/workspace={WORKSPACE_ALIASES[arm]}/" for arm in order
        }
        pair: dict[str, Any] = dict(order=order, prefixes=prefixes, arms={}, inventory={}, actors={})
        pairs.append(pair)

        inline = None
        for arm in order:
            prefix = prefixes[arm]
            head = prefix.rstrip("/") + (INDEXED_HEAD if arm == "inline" else STOCK_HEAD)
            versions: list[dict[str, Any]] = []
            pair["inventory"][arm] = dict(before=snapshot(prefix, versions))
            run_role, verify_role = f"{arm}-fold-run", f"{arm}-fold-verify"
            actor(pair, trial, run_role)
            initial = put(head, run_role, 0)
            record(versions, initial)
            samples: list[dict[str, Any]] = [
                dict(
                    phase="activation",
                    attempt_end=1,
                    requests=[initial],
                    result=dict(
                        seed_schemas=100,
                        seed_generator_input_sha256="d" * 64,
                    ),
                )
            ]
            phases = ["foreground"] * 16
            if arm == "stock":
                phases += ["stock-consolidation"]
            else:
                phases += ["pack"] * 8 + ["consolidation"] * 3 + ["checkpoint", "terminal-checkpoint"]
            previous = initial
            for number, phase in enumerate(phases, 1):
                cas = put(head, run_role, number, previous["etag"])
                rows = [cas]
                if arm == "inline" and phase != "foreground":
                    rows.insert(0, put(prefix + f"payload-{number}", run_role, number))
                for row in rows:
                    record(versions, row)
                result = dict(
                    response=dict(
                        kind="schema",
                        value=dict(
                            name=f"n{number - 1:02}",
                            ownerPrincipalId="alice",
                        ),
                    )
                )
                samples.append(
                    dict(
                        phase=phase,
                        requests=rows,
                        result=result,
                        attempt_end=samples[-1]["attempt_end"] + len(rows),
                    )
                )
                previous = cas
            actor(pair, trial, verify_role)
            readback = ("exact-read", "replay") * 2 + (
                "changed-digest",
                "changed-caller",
            )
            for number, (phase, observed) in enumerate(
                zip(readback, [0, 0, 1, 1, True, True], strict=True), 1
            ):
                samples.append(
                    dict(
                        phase=phase,
                        requests=[read(previous, verify_role)],
                        result=observed,
                        attempt_end=number,
                    )
                )
            pair["arms"][arm] = samples
            pair["inventory"][arm]["after_workload"] = snapshot(prefix, versions)
            if arm == "inline":
                inline = prefix, head, previous, versions

        assert inline is not None
        prefix, head, previous, versions = inline
        lose_role, reopen_role = "inline-fold-lose", "inline-fold-reopen"
        actor(pair, trial, lose_role)
        token = dict(
            revision=17,
            scope="tenant=moraine/workspace=fold-index",
            logical_id="manifest-id",
        )
        body = json.dumps(dict(current=token)).encode()
        cas = put(head, lose_role, 100, previous["etag"], len(body), response="dropped")
        cas["body_sha256"] = sha256(body).hexdigest()
        record(versions, cas)
        response = dict(
            kind="schema",
            value=dict(name="n16", id="schema-16", ownerPrincipalId="alice"),
        )
        request = dict(
            operation="create_schema",
            principal="alice",
            idempotency_key="n16",
            digest="e" * 64,
        )
        stored = dict(
            response=response,
            operationFamily=request["operation"],
            requestDigest=request["digest"],
            logicalSequence=17,
            authorityManifestId=token["logical_id"],
            binding=dict(
                principalId="alice",
                operationFamily=request["operation"],
                requestDigest=request["digest"],
            ),
        )
        records: list[list[Any]] = [
            ["kv/01-x", [1], None],
            ["kv/02-x", [2], None],
            ["kv/03-x", list(json.dumps(stored).encode()), 10],
            ["outbox/op-x", [4], None],
        ]
        pair["lost_cas"] = dict(
            phase="lost-cas",
            attempt_end=2,
            requests=[read(previous, lose_role), cas],
            head_body_base64=base64.b64encode(body).decode(),
            result=dict(outcome="Ambiguous", request=request, response=response, records=records),
        )
        current = dict(read(cas, reopen_role), response_bytes=len(body))
        pair["explicit_version_get"] = dict(
            current,
            principal=identity["inventory_principal"],
            bucket=identity["bucket"],
            captured_ns=clock,
            requested_version_id=cas["version_id"],
        )
        pair["inventory"]["inline"]["after_fault"] = snapshot(prefix, versions)
        actor(pair, trial, reopen_role)
        pair["reopen"] = dict(
            phase="reopened-receipt",
            attempt_end=1,
            requests=[current],
            result=dict(
                token=token,
                duplicate=True,
                request=deepcopy(request),
                response=deepcopy(response),
                records=deepcopy([row[:2] for row in records]),
                adapter_version=dict(e_tag=cas["etag"], version=cas["version_id"]),
            ),
        )
        pair["inventory"]["inline"]["after_replay"] = snapshot(prefix, versions)

    plan = dict(
        identity=deepcopy(identity),
        pairs=[deepcopy({key: pair[key] for key in ("order", "prefixes")}) for pair in pairs],
    )
    return dict(protocol=PROTOCOL, identity=identity, pairs=pairs), plan


class RegionalReceiptTests(TestCase):
    def setUp(self):
        for target in ("socket.socket", "socket.create_connection", "subprocess.Popen"):
            self.enterContext(
                patch(
                    target,
                    side_effect=RuntimeError(f"offline verifier called {target}"),
                )
            )
        self.receipt, self.plan = synthetic_receipt()

    def test_paired_synthetic_receipt_passes_offline(self):
        payloads = [json.dumps(value).encode() for value in (self.receipt, self.plan)]
        with (
            patch("sys.argv", ["fold_cost_regional.py", "--plan", "plan.json", "receipt.json"]),
            patch("pathlib.Path.read_bytes", side_effect=payloads),
            redirect_stdout(StringIO()) as output,
        ):
            main()
        self.assertEqual(output.getvalue(), "Offline receipt checks passed (synthetic)\n")

    def test_requires_complete_independent_inventories(self):
        for stage in ("after_workload", "after_fault", "after_replay"):
            for fault in (
                "extra",
                "duplicate",
                "missing",
                "marker",
                "truncated",
                "cursor",
                "delimiter",
                "wrong_prefix",
                "absent_versions",
                "unversioned",
                "writer",
            ):
                with self.subTest(stage=stage, fault=fault):
                    receipt = deepcopy(self.receipt)
                    snapshot = receipt["pairs"][0]["inventory"]["inline"][stage]
                    page = snapshot["page"]
                    match fault:
                        case "extra":
                            page["Versions"].append(dict(page["Versions"][0], VersionId="extra"))
                        case "duplicate":
                            page["Versions"].append(page["Versions"][0])
                        case "missing":
                            page["Versions"].pop(0)
                        case "marker":
                            page["DeleteMarkers"] = [{"Key": page["Prefix"] + "deleted"}]
                        case "truncated":
                            page["IsTruncated"] = True
                        case "cursor":
                            page["VersionIdMarker"] = "partial"
                        case "delimiter":
                            page["Delimiter"] = "/"
                        case "wrong_prefix":
                            page["Prefix"] += "only-head/"
                        case "absent_versions":
                            del page["Versions"]
                        case "unversioned":
                            snapshot["versioning"] = "Suspended"
                        case "writer":
                            snapshot["principal"] = receipt["identity"]["writer_principal"]
                    with self.assertRaises((AssertionError, KeyError)):
                        verify(receipt, self.plan)

    def test_checks_current_and_requested_version_head_identity(self):
        for source in ("current", "explicit"):
            for field, value in dict(
                etag='"wrong"',
                version_id="wrong",
                body_sha256="f" * 64,
                response_bytes=1,
                range="bytes=0-1",
                requested_version_id="wrong",
            ).items():
                with (
                    self.subTest(source=source, field=field),
                    self.assertRaises(AssertionError),
                ):
                    receipt = deepcopy(self.receipt)
                    pair = receipt["pairs"][0]
                    row = (
                        pair["reopen"]["requests"][0] if source == "current" else pair["explicit_version_get"]
                    )
                    row[field] = value
                    verify(receipt, self.plan)

    def test_requires_original_replay_and_zero_mutation(self):
        for field, value in dict(duplicate=False, records=[], response={}, request={}).items():
            with self.subTest(field=field), self.assertRaises(AssertionError):
                receipt = deepcopy(self.receipt)
                receipt["pairs"][0]["reopen"]["result"][field] = value
                verify(receipt, self.plan)

        for method, status in (
            ("PUT", 412),
            ("PUT", 200),
            ("DELETE", 204),
            ("POST", 200),
        ):
            with (
                self.subTest(method=method, status=status),
                self.assertRaisesRegex(AssertionError, "mutation attempt"),
            ):
                receipt = deepcopy(self.receipt)
                reopen = receipt["pairs"][0]["reopen"]
                reopen["requests"].append(dict(reopen["requests"][0], method=method, storage_status=status))
                reopen["attempt_end"] += 1
                verify(receipt, self.plan)

    def test_requires_storage_ack_and_lost_delivery(self):
        for field, replacement in (
            ("storage_status", 412),
            ("response", 200),
            ("if_match", None),
            ("applied", False),
        ):
            with self.subTest(field=field), self.assertRaises(AssertionError):
                receipt = deepcopy(self.receipt)
                receipt["pairs"][0]["lost_cas"]["requests"][-1][field] = replacement
                verify(receipt, self.plan)
        self.receipt["pairs"][0]["lost_cas"]["head_body_base64"] = base64.b64encode(b"other").decode()
        with self.assertRaises(AssertionError):
            verify(self.receipt, self.plan)

    def test_binds_order_source_and_fresh_scopes(self):
        receipt, plan = self.receipt, self.plan
        for field in ("source_sha", "source_tree", "binary_sha256", "writer_principal"):
            with (
                self.subTest(field=field),
                self.assertRaisesRegex(AssertionError, "actor .* mismatch"),
            ):
                wrong = deepcopy(receipt)
                wrong["pairs"][0]["actors"]["inline-fold-reopen"][field] = "different"
                verify(wrong, plan)
        with self.assertRaisesRegex(AssertionError, "execution order"):
            wrong = deepcopy(receipt)
            wrong["pairs"][0]["actors"]["inline-fold-run"]["started_ns"] = 0
            verify(wrong, plan)
        with self.assertRaisesRegex(AssertionError, "prefix reused"):
            wrong, repeated = deepcopy(receipt), deepcopy(plan)
            wrong["pairs"][1]["prefixes"] = wrong["pairs"][0]["prefixes"]
            repeated["pairs"][1]["prefixes"] = repeated["pairs"][0]["prefixes"]
            verify(wrong, repeated)
        with self.assertRaisesRegex(AssertionError, "order must alternate"):
            wrong = deepcopy(receipt)
            wrong["pairs"][1]["order"].reverse()
            verify(wrong, plan)
        with self.assertRaisesRegex(AssertionError, "unsupported receipt protocol"):
            verify({"protocol": "fold-cost-versioned-v2"}, plan)
