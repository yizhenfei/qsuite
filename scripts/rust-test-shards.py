#!/usr/bin/env python3
"""Deterministic, leak-proof Rust workspace test shard resolver for CI."""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from collections.abc import Iterable
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

# Keep qsuite-worker-proto with qworker so Cargo naturally unifies the
# `backtest` feature enabled by bins/qworker/Cargo.toml. Keep
# qsuite-strategy-compiler separated from qsuited/qdata to avoid 4-core CPU
# contention between nested cargo builds and CLI integration tests.
SHARD_CONTROL: tuple[str, ...] = (
    "qsuite-jobs",
    "qworker",
    "qsuite",
    "qsuite-worker-proto",
    "qsuite-strategy-compiler",
)
SHARD_BINS: tuple[str, ...] = ("qsuited", "qdata")
VALID_SHARDS: tuple[str, ...] = ("control", "bins", "crates")
QWORKER_SHARDS: frozenset[str] = frozenset(("all", "control", "bins"))


def load_workspace_members(root: Path = ROOT) -> list[str]:
    """Read workspace member package names from ``cargo metadata`` without compiling."""
    proc = subprocess.run(
        ["cargo", "metadata", "--no-deps", "--format-version", "1"],
        cwd=root,
        check=True,
        capture_output=True,
        text=True,
    )
    metadata = json.loads(proc.stdout)
    member_ids = set(metadata["workspace_members"])
    names = [
        pkg["name"]
        for pkg in metadata["packages"]
        if pkg["id"] in member_ids
    ]
    return names


def resolve_shards(members: Iterable[str]) -> dict[str, list[str]]:
    """Partition workspace members into disjoint, exhaustive CI test shards."""
    member_list = list(members)
    all_members = set(member_list)
    if len(all_members) != len(member_list):
        raise ValueError("Duplicate package names detected in workspace members.")

    explicit_seen: set[str] = set()
    for shard_name, explicit in (("control", SHARD_CONTROL), ("bins", SHARD_BINS)):
        for pkg in explicit:
            if pkg not in all_members:
                raise ValueError(
                    f"Explicit shard '{shard_name}' references missing workspace member: {pkg}"
                )
            if pkg in explicit_seen:
                raise ValueError(
                    f"Workspace member '{pkg}' is assigned to multiple explicit shards."
                )
            explicit_seen.add(pkg)

    crates = sorted(all_members - explicit_seen)
    shards: dict[str, list[str]] = {
        "control": list(SHARD_CONTROL),
        "bins": list(SHARD_BINS),
        "crates": crates,
    }

    union: set[str] = set()
    for shard_name, pkgs in shards.items():
        if not pkgs:
            raise ValueError(f"Shard '{shard_name}' is empty.")
        overlap = union.intersection(pkgs)
        if overlap:
            raise ValueError(
                f"Shard '{shard_name}' overlaps with earlier shards: {sorted(overlap)}"
            )
        union.update(pkgs)

    if union != all_members:
        missing = sorted(all_members - union)
        extra = sorted(union - all_members)
        raise ValueError(
            f"Shard partition does not match workspace members (missing={missing}, extra={extra})."
        )

    return shards


def needs_qworker(shard: str) -> bool:
    """Return whether running tests for ``shard`` requires building the ``qworker`` binary."""
    if shard != "all" and shard not in VALID_SHARDS:
        raise ValueError(f"Unknown shard: {shard}")
    return shard in QWORKER_SHARDS


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument(
        "--shard",
        choices=VALID_SHARDS,
        help="Print package names belonging to the given shard, one per line.",
    )
    group.add_argument(
        "--check",
        action="store_true",
        help="Validate shard invariants against the live Cargo workspace and print a summary.",
    )
    group.add_argument(
        "--needs-qworker",
        choices=("all", *VALID_SHARDS),
        help="Print 'true' or 'false' indicating whether the shard requires building qworker.",
    )
    args = parser.parse_args(argv)

    if args.needs_qworker is not None:
        print("true" if needs_qworker(args.needs_qworker) else "false")
        return 0

    members = load_workspace_members(ROOT)
    shards = resolve_shards(members)

    if args.check:
        total = sum(len(pkgs) for pkgs in shards.values())
        summary = ", ".join(f"{name}={len(shards[name])}" for name in VALID_SHARDS)
        print(f"Shard check ok ({total} workspace members): {summary}")
        return 0

    for pkg in shards[args.shard]:
        print(pkg)
    return 0


if __name__ == "__main__":
    sys.exit(main())
