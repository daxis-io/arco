#!/usr/bin/env python3
"""Hold deny.toml's [bans] rules to every dependency edge in Cargo.lock.

cargo-deny applies `[bans].deny` to a crate graph that it rebuilds from cargo
metadata. cargo-deny 0.18.9, the version CI installs, leaves out a dependency
that is switched on only through another crate's weak dependency feature
(`dep?/feature`; fixed in cargo-deny 0.19.1). A banned crate reached that way
passes `cargo deny check bans`, and `cargo deny check advisories` never sees
it. reqsign's quick-xml 0.37.5 dependency is such an edge, which is why
cargo-deny 0.18.9 reports the `reqsign` wrapper as unused.

Cargo.lock lists every dependency that Cargo resolved for any feature, target
or dev-dependency, however it was switched on. This checker:

* applies the `[bans].deny` wrapper rule to those edges: a banned crate may be
  a direct dependency only of its listed wrappers, or of nothing when the entry
  lists none; and
* checks that the crates in TEST_ONLY are reachable only from the workspace
  members allowed to depend on them.
"""

from __future__ import annotations

import argparse
import re
import sys
import tomllib
from collections import deque
from dataclasses import dataclass
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]

# Crates with open advisories that only test-only workspace members may reach,
# directly or transitively. Each key is a cargo-deny package spec.
TEST_ONLY: dict[str, tuple[str, ...]] = {
    # RUSTSEC-2026-0194 and RUSTSEC-2026-0195 (tracking #327): production
    # storage resolves quick-xml 0.41; the iceberg 0.8 REST client still
    # resolves older copies through reqsign and opendal.
    "quick-xml:<0.41": ("arco-integration-tests",),
}

_COMPARATOR_RE = re.compile(r"(<=|>=|<|>|=)\s*(\d+)(?:\.(\d+))?(?:\.(\d+))?")
_VERSION_RE = re.compile(r"(\d+)\.(\d+)\.(\d+)(-[0-9A-Za-z.-]+)?(\+[0-9A-Za-z.-]+)?")

Version = tuple[int, int, int]


def _parse_version(text: str) -> Version:
    match = _VERSION_RE.fullmatch(text)
    if match is None:
        raise ValueError(f"unparsable version {text!r}")
    if match.group(4):
        raise ValueError(
            f"pre-release version {text!r} cannot be matched safely; "
            "extend check_locked_bans.py before locking one"
        )
    return (int(match.group(1)), int(match.group(2)), int(match.group(3)))


def _comparator(text: str) -> tuple[Version, Version | None]:
    """Returns the [lower, upper) range of one Cargo comparator.

    Partial versions follow Cargo: `<0.41` is `<0.41.0`, `<=0.41` is
    `<0.42.0`, `>0.41` is `>=0.42.0` and `=0.41` is `>=0.41.0, <0.42.0`.
    """
    match = _COMPARATOR_RE.fullmatch(text.strip())
    if match is None:
        raise ValueError(
            f"unsupported version requirement {text!r}: use <, <=, >, >= or = "
            "comparators, or extend check_locked_bans.py"
        )
    operator = match.group(1)
    parts = [int(part) for part in match.group(2, 3, 4) if part is not None]
    floor = (parts + [0, 0])[:3]
    if len(parts) == 3:
        if operator == ">":
            floor[2] += 1
        ceiling = [floor[0], floor[1], floor[2] + 1]
    elif len(parts) == 2:
        ceiling = [parts[0], parts[1] + 1, 0]
    else:
        ceiling = [parts[0] + 1, 0, 0]
    low, high = tuple(floor), tuple(ceiling)
    if operator == "<":
        return (0, 0, 0), low
    if operator == "<=":
        return (0, 0, 0), high
    if operator == ">":
        return (high if len(parts) < 3 else low), None
    if operator == ">=":
        return low, None
    return low, high


@dataclass(frozen=True)
class PackageSpec:
    """A cargo-deny package spec: `name`, `name@x.y.z` or `name:<requirement>`."""

    name: str
    ranges: tuple[tuple[Version, Version | None], ...]

    def matches(self, name: str, version: str) -> bool:
        if name != self.name:
            return False
        if not self.ranges:
            return True
        parsed = _parse_version(version)
        return all(
            low <= parsed and (high is None or parsed < high) for low, high in self.ranges
        )


def parse_spec(spec: str) -> PackageSpec:
    if ":" in spec:
        name, requirement = spec.split(":", 1)
        ranges = tuple(_comparator(part) for part in requirement.split(","))
    elif "@" in spec:
        name, exact = spec.split("@", 1)
        version = _parse_version(exact)
        ranges = ((version, (version[0], version[1], version[2] + 1)),)
    else:
        name, ranges = spec, ()
    if not re.fullmatch(r"[A-Za-z0-9_-]+", name):
        raise ValueError(f"unsupported package spec {spec!r}")
    return PackageSpec(name, ranges)


class LockGraph:
    """The packages and dependency edges recorded in a Cargo.lock."""

    def __init__(self, packages: list[dict]) -> None:
        self.packages = packages
        by_name: dict[str, list[int]] = {}
        for index, package in enumerate(packages):
            by_name.setdefault(package["name"], []).append(index)
        self.dependencies: list[set[int]] = [set() for _ in packages]
        self.dependents: list[set[int]] = [set() for _ in packages]
        for index, package in enumerate(packages):
            for reference in package.get("dependencies", []):
                target = self._resolve(reference, by_name)
                self.dependencies[index].add(target)
                self.dependents[target].add(index)

    @classmethod
    def parse(cls, text: str) -> LockGraph:
        return cls(tomllib.loads(text).get("package", []))

    def _resolve(self, reference: str, by_name: dict[str, list[int]]) -> int:
        name, _, rest = reference.partition(" ")
        version, _, source = rest.partition(" ")
        candidates = [
            index
            for index in by_name.get(name, [])
            if (not version or self.packages[index]["version"] == version)
            and (not source or f"({self.packages[index].get('source')})" == source)
        ]
        if len(candidates) != 1:
            raise ValueError(f"Cargo.lock dependency {reference!r} does not name one package")
        return candidates[0]

    def label(self, index: int) -> str:
        package = self.packages[index]
        return f"{package['name']} {package['version']}"

    def matching(self, spec: PackageSpec) -> list[int]:
        return [
            index
            for index, package in enumerate(self.packages)
            if spec.matches(package["name"], package["version"])
        ]

    def member_index(self, name: str) -> int | None:
        """Returns the path package that is the workspace member `name`."""
        for index, package in enumerate(self.packages):
            if package["name"] == name and "source" not in package:
                return index
        return None


def workspace_members(root: Path) -> set[str]:
    manifest = tomllib.loads((root / "Cargo.toml").read_text(encoding="utf-8"))
    names = set()
    if "package" in manifest:
        names.add(manifest["package"]["name"])
    for member in manifest.get("workspace", {}).get("members", []):
        if any(character in member for character in "*?["):
            raise ValueError(f"workspace member glob {member!r} is not supported")
        member_manifest = tomllib.loads((root / member / "Cargo.toml").read_text(encoding="utf-8"))
        names.add(member_manifest["package"]["name"])
    return names


def wrapper_problems(deny_toml: str, graph: LockGraph) -> list[str]:
    """Applies cargo-deny's `[bans].deny` wrapper rule to every locked edge."""
    entries = tomllib.loads(deny_toml).get("bans", {}).get("deny", [])
    problems: list[str] = []
    for position, entry in enumerate(entries):
        if isinstance(entry, str):
            spec_text, wrappers = entry, None
        elif isinstance(entry, dict) and isinstance(entry.get("crate"), str):
            spec_text, wrappers = entry["crate"], entry.get("wrappers")
        else:
            problems.append(f"[bans].deny[{position}] has no `crate` spec")
            continue
        try:
            spec = parse_spec(spec_text)
        except ValueError as error:
            problems.append(f"[bans].deny[{position}]: {error}")
            continue
        for index in graph.matching(spec):
            if wrappers is None:
                problems.append(f"{spec_text}: {graph.label(index)} is banned but locked")
                continue
            for parent in sorted(graph.dependents[index], key=graph.label):
                if graph.packages[parent]["name"] not in wrappers:
                    problems.append(
                        f"{spec_text}: {graph.label(parent)} depends directly on "
                        f"{graph.label(index)}, but only {', '.join(wrappers)} may"
                    )
    return problems


def confinement_problems(
    graph: LockGraph, members: set[str], test_only: dict[str, tuple[str, ...]]
) -> list[str]:
    """Reports workspace members that reach a TEST_ONLY crate without permission."""
    member_of = {
        index: name
        for name in members
        if (index := graph.member_index(name)) is not None
    }
    problems: list[str] = []
    for spec_text, allowed in test_only.items():
        problems.extend(
            f"{spec_text}: {name} is not a workspace member"
            for name in allowed
            if name not in members
        )
        # Walk dependents outward from the matching packages; `toward` records
        # the next hop back to a match so each finding names a concrete path.
        targets = graph.matching(parse_spec(spec_text))
        toward: dict[int, int | None] = {index: None for index in targets}
        queue = deque(targets)
        while queue:
            index = queue.popleft()
            for parent in sorted(graph.dependents[index]):
                if parent not in toward:
                    toward[parent] = index
                    queue.append(parent)
        for index in sorted(toward, key=graph.label):
            name = member_of.get(index)
            if name is None or name in allowed:
                continue
            path = [index]
            while (step := toward[path[-1]]) is not None:
                path.append(step)
            problems.append(
                f"{spec_text}: workspace member {name} reaches "
                f"{' -> '.join(graph.label(hop) for hop in path)}; only "
                f"{', '.join(allowed)} may"
            )
    return problems


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--root",
        type=Path,
        default=REPO_ROOT,
        help="workspace root holding Cargo.toml, Cargo.lock and deny.toml",
    )
    args = parser.parse_args(argv)

    graph = LockGraph.parse((args.root / "Cargo.lock").read_text(encoding="utf-8"))
    deny_toml = (args.root / "deny.toml").read_text(encoding="utf-8")
    problems = wrapper_problems(deny_toml, graph) + confinement_problems(
        graph, workspace_members(args.root), TEST_ONLY
    )
    if problems:
        print("Cargo.lock violates the deny.toml [bans] rules:", file=sys.stderr)
        for problem in problems:
            print(f"  - {problem}", file=sys.stderr)
        return 1

    for spec_text in TEST_ONLY:
        for index in graph.matching(parse_spec(spec_text)):
            parents = ", ".join(sorted(graph.label(p) for p in graph.dependents[index]))
            print(f"{spec_text}: {graph.label(index)} <- {parents or 'nothing'}")
    print("Cargo.lock satisfies the deny.toml [bans] rules on every locked edge")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
