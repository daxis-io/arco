#!/usr/bin/env python3
"""Exercise the format-9 catalog publication boundary on loopback S3."""

import argparse
import json
from pathlib import Path

from moraine_one_put_loopback import Fixture, Run, report

WORKSPACE = "catalog-boundary"
SEED = ("01941234-5678-7def-8abc-123456789a11", "seed", "seed")
CREATE = ("01941234-5678-7def-8abc-123456789a12", "target", "original")


def exercise(fixture, run):
    def actor(label, command, *args):
        return run(label, WORKSPACE, command, *args)

    actor("seed", "stock-create", *SEED)
    result, rows = actor("create", "stock-create", *CREATE)
    assert result["status"] == "returned"
    puts = [r for r in rows if r["method"] == "PUT"]
    assert len(puts) == 1, [r["path"] for r in puts]


def main():
    if not __debug__:
        raise SystemExit("qualification requires assertions enabled")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("executable", type=lambda p: Path(p).resolve(strict=True))
    args = parser.parse_args()
    fixture = Fixture()
    exercise(fixture, Run(fixture, args.executable))
    print(json.dumps(report(fixture), indent=2))


if __name__ == "__main__":
    main()
