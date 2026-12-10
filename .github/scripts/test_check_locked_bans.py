"""Regression tests for the Cargo.lock re-check of deny.toml's [bans] rules."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import check_locked_bans  # noqa: E402
from check_locked_bans import (  # noqa: E402
    REPO_ROOT,
    LockGraph,
    confinement_problems,
    parse_spec,
    wrapper_problems,
    workspace_members,
)

REGISTRY = "registry+https://github.com/rust-lang/crates.io-index"


def lock(*packages: tuple[str, str, str | None, list[str]]) -> LockGraph:
    """Builds a Cargo.lock graph from (name, version, source, dependencies)."""
    blocks = ["version = 4\n"]
    for name, version, source, dependencies in packages:
        lines = ["[[package]]", f'name = "{name}"', f'version = "{version}"']
        if source is not None:
            lines.append(f'source = "{source}"')
        if dependencies:
            lines.append("dependencies = [")
            lines.extend(f' "{dependency}",' for dependency in dependencies)
            lines.append("]")
        blocks.append("\n".join(lines) + "\n")
    return LockGraph.parse("\n".join(blocks))


# A locked shape the [bans] chain confined until the iceberg 0.8 REST client was
# replaced (#327). reqsign reaches quick-xml 0.37.5 only through opendal's weak
# `reqsign?/services-aws` feature, the edge that cargo-deny 0.18.9 leaves out
# of its graph.
ICEBERG_CLIENT = (
    ("arco-integration-tests", "0.3.0", None, ["iceberg", "iceberg-catalog-rest"]),
    ("iceberg-catalog-rest", "0.8.0", REGISTRY, ["iceberg"]),
    ("iceberg", "0.8.0", REGISTRY, ["opendal", "reqsign"]),
    ("opendal", "0.55.0", REGISTRY, ["quick-xml 0.38.4", "reqsign"]),
    ("reqsign", "0.16.5", REGISTRY, ["quick-xml 0.37.5"]),
    ("quick-xml", "0.37.5", REGISTRY, []),
    ("quick-xml", "0.38.4", REGISTRY, []),
)
PRODUCTION_STORAGE = (
    ("arco-storage-s3", "0.3.0", None, ["object_store"]),
    ("object_store", "0.11.2", None, ["quick-xml 0.41.0"]),
    ("quick-xml", "0.41.0", REGISTRY, []),
)
MEMBERS = {"arco-integration-tests", "arco-storage-s3"}
TEST_ONLY = {"quick-xml:<0.41": ("arco-integration-tests",)}

CHAIN = """
[bans]
deny = [
    { crate = "quick-xml:<0.41", wrappers = ["opendal", "reqsign"] },
    { crate = "opendal", wrappers = ["iceberg"] },
    { crate = "reqsign", wrappers = ["iceberg", "opendal"] },
    { crate = "iceberg", wrappers = ["arco-integration-tests", "iceberg-catalog-rest"] },
    { crate = "iceberg-catalog-rest", wrappers = ["arco-integration-tests"] },
]
"""


class WrapperRuleTest(unittest.TestCase):
    def test_chain_holds_when_every_direct_dependent_is_a_wrapper(self) -> None:
        graph = lock(*ICEBERG_CLIENT, *PRODUCTION_STORAGE)
        self.assertEqual(wrapper_problems(CHAIN, graph), [])

    def test_weak_feature_edge_counts_like_any_other_locked_edge(self) -> None:
        # Dropping reqsign from the quick-xml wrappers passes cargo-deny 0.18.9,
        # which never sees reqsign's quick-xml dependency.
        graph = lock(*ICEBERG_CLIENT, *PRODUCTION_STORAGE)
        mutated = CHAIN.replace('wrappers = ["opendal", "reqsign"]', 'wrappers = ["opendal"]')
        problems = wrapper_problems(mutated, graph)
        self.assertEqual(len(problems), 1, problems)
        self.assertIn("reqsign 0.16.5 depends directly on quick-xml 0.37.5", problems[0])

    def test_new_direct_dependent_of_an_unpatched_copy_is_reported(self) -> None:
        graph = lock(
            *ICEBERG_CLIENT,
            ("arco-storage-s3", "0.3.0", None, ["object_store"]),
            ("object_store", "0.11.2", None, ["quick-xml 0.37.5"]),
        )
        problems = wrapper_problems(CHAIN, graph)
        self.assertEqual(len(problems), 1, problems)
        self.assertIn("object_store 0.11.2 depends directly on quick-xml 0.37.5", problems[0])

    def test_version_requirement_limits_which_copies_are_banned(self) -> None:
        graph = lock(*PRODUCTION_STORAGE)
        self.assertEqual(wrapper_problems(CHAIN, graph), [])

    def test_ban_without_wrappers_rejects_every_locked_copy(self) -> None:
        graph = lock(*PRODUCTION_STORAGE)
        problems = wrapper_problems('[bans]\ndeny = ["object_store"]\n', graph)
        self.assertEqual(len(problems), 1, problems)
        self.assertIn("object_store 0.11.2 is banned", problems[0])

    def test_missing_bans_section_has_nothing_to_check(self) -> None:
        self.assertEqual(wrapper_problems("", lock(*PRODUCTION_STORAGE)), [])


class ConfinementTest(unittest.TestCase):
    def test_test_only_member_may_reach_unpatched_copies(self) -> None:
        graph = lock(*ICEBERG_CLIENT, *PRODUCTION_STORAGE)
        self.assertEqual(confinement_problems(graph, MEMBERS, TEST_ONLY), [])

    def test_production_member_reaching_an_unpatched_copy_is_reported_with_its_path(
        self,
    ) -> None:
        graph = lock(
            *ICEBERG_CLIENT,
            ("arco-storage-s3", "0.3.0", None, ["object_store"]),
            ("object_store", "0.11.2", None, ["reqsign"]),
        )
        problems = confinement_problems(graph, MEMBERS, TEST_ONLY)
        self.assertEqual(len(problems), 1, problems)
        self.assertIn(
            "arco-storage-s3 0.3.0 -> object_store 0.11.2 -> reqsign 0.16.5 -> quick-xml 0.37.5",
            problems[0],
        )

    def test_allowed_member_must_be_a_workspace_member(self) -> None:
        graph = lock(*PRODUCTION_STORAGE)
        problems = confinement_problems(
            graph, {"arco-storage-s3"}, {"quick-xml:<0.41": ("arco-integration-tests",)}
        )
        self.assertEqual(len(problems), 1, problems)
        self.assertIn("arco-integration-tests is not a workspace member", problems[0])


class PackageSpecTest(unittest.TestCase):
    def test_partial_versions_follow_cargo_comparator_rules(self) -> None:
        cases = [
            ("quick-xml:<0.41", "0.40.9", True),
            ("quick-xml:<0.41", "0.41.0", False),
            ("quick-xml:<=0.41", "0.41.7", True),
            ("quick-xml:<=0.41", "0.42.0", False),
            ("quick-xml:>0.41", "0.41.9", False),
            ("quick-xml:>0.41", "0.42.0", True),
            ("quick-xml:>=0.37, <0.39", "0.38.4", True),
            ("quick-xml:>=0.37, <0.39", "0.39.0", False),
            ("quick-xml:=0.41", "0.41.3", True),
            ("quick-xml:=0.41", "0.42.0", False),
            ("quick-xml@0.37.5", "0.37.5", True),
            ("quick-xml@0.37.5", "0.37.6", False),
            ("quick-xml", "9.9.9", True),
            ("quick-xml:<1", "0.99.0", True),
            ("quick-xml:<1", "1.0.0", False),
            ("quick-xml:<0.41", "0.40.0+build.7", True),
        ]
        for spec, version, expected in cases:
            with self.subTest(spec=spec, version=version):
                self.assertEqual(parse_spec(spec).matches("quick-xml", version), expected)

    def test_other_names_never_match(self) -> None:
        self.assertFalse(parse_spec("quick-xml:<0.41").matches("quick-xml-derive", "0.1.0"))

    def test_unsupported_requirements_fail_closed(self) -> None:
        for spec in ["quick-xml:^0.37", "quick-xml:~0.37", "quick-xml:0.37", "quick-xml:<0.x"]:
            with self.subTest(spec=spec), self.assertRaises(ValueError):
                parse_spec(spec)

    def test_pre_release_versions_fail_closed(self) -> None:
        with self.assertRaises(ValueError):
            parse_spec("quick-xml:<0.41").matches("quick-xml", "0.41.0-rc.1")


class LockGraphTest(unittest.TestCase):
    def test_dependency_references_resolve_by_name_version_and_source(self) -> None:
        graph = lock(
            ("app", "0.1.0", None, ["memchr", "quick-xml 0.37.5", f"quick-xml 0.41.0 ({REGISTRY})"]),
            ("memchr", "2.7.6", REGISTRY, []),
            ("quick-xml", "0.37.5", REGISTRY, []),
            ("quick-xml", "0.41.0", REGISTRY, []),
        )
        app = graph.member_index("app")
        self.assertEqual(
            sorted(graph.label(index) for index in graph.dependencies[app]),
            ["memchr 2.7.6", "quick-xml 0.37.5", "quick-xml 0.41.0"],
        )

    def test_unresolvable_dependency_reference_is_an_error(self) -> None:
        with self.assertRaises(ValueError):
            lock(("app", "0.1.0", None, ["quick-xml 0.36.0"]), ("quick-xml", "0.37.5", REGISTRY, []))


class CommittedRepositoryTest(unittest.TestCase):
    def test_committed_lock_satisfies_bans_and_confinement(self) -> None:
        graph = LockGraph.parse((REPO_ROOT / "Cargo.lock").read_text(encoding="utf-8"))
        deny_toml = (REPO_ROOT / "deny.toml").read_text(encoding="utf-8")
        members = workspace_members(REPO_ROOT)
        self.assertIn("arco-integration-tests", members)
        self.assertEqual(wrapper_problems(deny_toml, graph), [])
        self.assertEqual(
            confinement_problems(graph, members, check_locked_bans.TEST_ONLY), []
        )


if __name__ == "__main__":
    unittest.main()
