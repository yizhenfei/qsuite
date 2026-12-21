"""Offline unit tests for scripts/rust-test-shards.py."""

from __future__ import annotations

import importlib.util
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SCRIPT_PATH = ROOT / "scripts" / "rust-test-shards.py"

_SPEC = importlib.util.spec_from_file_location("rust_test_shards", SCRIPT_PATH)
assert _SPEC is not None and _SPEC.loader is not None
shards_mod = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(shards_mod)


class RustTestShardsTest(unittest.TestCase):
    def test_live_workspace_partition_is_exhaustive_and_disjoint(self) -> None:
        members = shards_mod.load_workspace_members(ROOT)
        shards = shards_mod.resolve_shards(members)

        self.assertEqual(set(shards.keys()), {"control", "bins", "crates"})
        seen: list[str] = []
        for name in ("control", "bins", "crates"):
            self.assertTrue(shards[name], f"shard {name} must be non-empty")
            seen.extend(shards[name])
        self.assertEqual(len(seen), len(set(seen)))
        self.assertEqual(set(seen), set(members))
        self.assertEqual(shards["crates"], sorted(shards["crates"]))

    def test_worker_proto_stays_with_qworker_for_backtest_unification(self) -> None:
        members = shards_mod.load_workspace_members(ROOT)
        shards = shards_mod.resolve_shards(members)
        owner = {
            pkg: shard_name
            for shard_name, pkgs in shards.items()
            for pkg in pkgs
        }
        self.assertEqual(owner["qsuite-worker-proto"], owner["qworker"])

    def test_new_crate_automatically_lands_in_crates_shard(self) -> None:
        members = list(shards_mod.SHARD_CONTROL) + list(shards_mod.SHARD_BINS) + [
            "qsuite-core",
            "qsuite-future-crate",
        ]
        shards = shards_mod.resolve_shards(members)
        self.assertEqual(shards["crates"], ["qsuite-core", "qsuite-future-crate"])

    def test_missing_explicit_member_raises(self) -> None:
        members = [
            pkg
            for pkg in list(shards_mod.SHARD_CONTROL) + list(shards_mod.SHARD_BINS)
            if pkg != "qsuite-jobs"
        ] + ["qsuite-core"]
        with self.assertRaisesRegex(ValueError, "qsuite-jobs"):
            shards_mod.resolve_shards(members)

    def test_empty_crates_complement_raises(self) -> None:
        members = list(shards_mod.SHARD_CONTROL) + list(shards_mod.SHARD_BINS)
        with self.assertRaisesRegex(ValueError, "crates.*empty"):
            shards_mod.resolve_shards(members)

    def test_duplicate_workspace_member_raises(self) -> None:
        members = list(shards_mod.SHARD_CONTROL) + list(shards_mod.SHARD_BINS) + [
            "qsuite-core",
            "qsuite-core",
        ]
        with self.assertRaisesRegex(ValueError, "Duplicate"):
            shards_mod.resolve_shards(members)

    def test_needs_qworker_policy(self) -> None:
        self.assertTrue(shards_mod.needs_qworker("all"))
        self.assertTrue(shards_mod.needs_qworker("control"))
        self.assertTrue(shards_mod.needs_qworker("bins"))
        self.assertFalse(shards_mod.needs_qworker("crates"))
        with self.assertRaises(ValueError):
            shards_mod.needs_qworker("invalid")


if __name__ == "__main__":
    unittest.main()
