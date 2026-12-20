import copy
import hashlib
import subprocess
import tempfile
import unittest
from pathlib import Path

if __package__:
    from .release_gate import inspect_range
else:
    from release_gate import inspect_range


class GateTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.git("init", "-q")
        self.git("config", "user.email", "test@example.org")
        self.git("config", "user.name", "Test")
        self.git("config", "commit.gpgsign", "false")
        self.git("config", "core.hooksPath", "/dev/null")
        self.write("scripts/release_manager.py", "manager")
        self.base = self.commit("Initial manager")

    def git(self, *args):
        return subprocess.check_output(["git", "-C", str(self.root), *args], text=True).strip()

    def write(self, path, content):
        p = self.root / path
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(content)

    def commit(self, message):
        self.git("add", ".")
        self.git("commit", "-qm", message)
        return self.git("rev-parse", "HEAD")

    def integration(self, path="crates/engine.rs", risk="normal"):
        self.git("checkout", "-qb", "rd-test", self.base)
        self.write(path, "new code")
        source = self.commit("RD implementation")
        self.git("checkout", "--detach", self.base)
        tree = self.git("merge-tree", "--write-tree", self.base, source).splitlines()[0]
        tested = self.git("commit-tree", tree, "-p", self.base, "-p", source, "-m", "Merge\n\nQSuite-QA: #12")
        revision = hashlib.sha256(f"IC1:{source}".encode()).hexdigest()[:32]
        data = {
            "number": 12,
            "state": "CLOSED",
            "labels": [],
            "author": {"login": "owner"},
            "comments": [
                {
                    "id": "IC1",
                    "author": {"login": "owner"},
                    "body": f"<!-- issue-flow: ready-for-qa commit={source} branch=rd-test risk={risk} -->\nRD tests",
                },
                {
                    "id": "IC2",
                    "author": {"login": "owner"},
                    "body": f"<!-- issue-flow: verify-pass commit={tested} qa={revision} base={self.base} risk={risk} -->\nIndependent evidence",
                },
            ],
        }
        return tested, data, revision

    def check(self, target, data):
        return inspect_range(self.root, self.base, target, lambda _: data, {"owner"})

    def test_verified_exact_integration_and_sensitive_paths(self):
        tested, data, _ = self.integration("Dockerfile")
        result = self.check(tested, data)
        self.assertEqual(result["issues"], [12])
        self.assertEqual(result["risk"], "review")
        self.assertTrue(result["full_image"])
        self.assertFalse(result["legacy"])

    def test_narrow_risk_redlines_and_normal_exemptions(self):
        for path, content in (
            ("Cargo.lock", "lock = 1\n"),
            ("scripts/sre_probe.py", "print(1)\n"),
            (".github/workflows/ci.yml", "name: ci\n"),
            ("crates/qsuite-store/src/schema_v2.sql", "ALTER TABLE t ADD COLUMN x INT;\n"),
            ("crates/qsuite-worker-proto/src/protocol.rs", "pub const PROTOCOL_VERSION: u32 = 12;\n"),
            ("bins/qsuited/src/auth.rs", "pub fn ok() {}\n"),
            ("crates/qsuite-factor-store/src/tests.rs", "DROP TABLE temp_t;\n"),
            ("scripts/test_foo.py", "db.execute('DROP TABLE t')\n"),
            ("crates/qsuite-jobs/tests/drop.rs", "DROP COLUMN old_col;\n"),
        ):
            with self.subTest(path=path):
                self.git("checkout", "--detach", self.base)
                self.write(path, content)
                target = self.commit(f"Normal change {path}")
                result = self.check(target, {})
                self.assertEqual(result["risk"], "normal", result["reasons"])
                self.assertFalse(result["full_image"])
        for path, content in (
            ("deploy/docker-compose.master.yml", "services: {}\n"),
            ("crates/qsuite-factor-store/src/schema_drop.sql", "drop table old_factors;\n"),
            ("crates/qsuite-jobs/src/store.rs", 'tx.execute_batch("ALTER TABLE jobs DROP COLUMN x;");\n'),
        ):
            with self.subTest(review_path=path):
                self.git("checkout", "--detach", self.base)
                self.write(path, content)
                target = self.commit(f"Review change {path}")
                result = self.check(target, {})
                self.assertEqual(result["risk"], "review")
                if path.startswith("deploy/"):
                    self.assertTrue(result["full_image"])
                else:
                    self.assertIn("destructive_schema_change", result["reasons"])

    def test_normal_code_is_autonomous(self):
        tested, data, _ = self.integration()
        self.assertEqual(self.check(tested, data)["risk"], "normal")

    def test_untrusted_stale_invalidated_or_open_reports_rejected(self):
        tested, original, revision = self.integration()
        for mutation in ("untrusted", "newround", "invalidated", "open", "base", "lower"):
            data = copy.deepcopy(original)
            if mutation == "untrusted":
                data["comments"][1]["author"]["login"] = "outsider"
            elif mutation == "newround":
                data["comments"].append(dict(data["comments"][0], id="IC3"))
            elif mutation == "invalidated":
                data["comments"].append(
                    {
                        "author": {"login": "owner"},
                        "body": f"<!-- issue-flow: qa-invalidated qa={revision} -->",
                    }
                )
            elif mutation == "open":
                data["state"] = "OPEN"
            elif mutation == "base":
                data["comments"][1]["body"] = data["comments"][1]["body"].replace(
                    f"base={self.base}", f"base={tested}"
                )
            else:
                data["comments"][0]["body"] = data["comments"][0]["body"].replace(
                    "risk=normal", "risk=review"
                )
            with self.subTest(mutation=mutation), self.assertRaises(ValueError):
                self.check(tested, data)

    def test_direct_code_is_classified_and_non_first_parent_baseline_rejected(self):
        self.write("crates/engine.rs", "unreviewed")
        target = self.commit("Direct main commit")
        direct = self.check(target, {})
        self.assertEqual(direct["direct"], [target])
        self.assertEqual(direct["direct_paths"], ["crates/engine.rs"])
        self.assertEqual(direct["risk"], "normal")
        self.assertFalse(direct["legacy"])
        self.assertFalse(direct["issues"])
        self.git("checkout", "--detach", self.base)
        self.write("other.rs", "other")
        side = self.commit("Separate history")
        with self.assertRaises(ValueError):
            inspect_range(self.root, side, target, lambda _: {}, {"owner"})

    def test_tree_mutation_cannot_reuse_successful_report(self):
        tested, data, _ = self.integration()
        self.git("checkout", "--detach", tested)
        self.write("extra.rs", "untested")
        self.git("add", ".")
        tree = self.git("write-tree")
        source = self.git("show", "-s", "--format=%P", tested).split()[1]
        tampered = self.git("commit-tree", tree, "-p", self.base, "-p", source, "-m", "QSuite-QA: #12")
        data["comments"][1]["body"] = data["comments"][1]["body"].replace(tested, tampered)
        with self.assertRaises(ValueError):
            self.check(tampered, data)

    def test_docs_deletion_is_exempt(self):
        self.write("docs/design.md", "a")
        base = self.commit("Documentation")
        (self.root / "docs/design.md").unlink()
        target = self.commit("Remove documentation")
        result = inspect_range(self.root, base, target, lambda _: self.fail("no issues expected"), {"owner"})
        self.assertTrue(result["docs_only"])

    def test_bootstrap_is_reviewed_once_and_later_code_is_not_legacy(self):
        self.git("checkout", "--orphan", "legacy")
        self.git("rm", "-rf", ".")
        self.write("old.rs", "old")
        base = self.commit("Old deployed system")
        self.write("scripts/release_manager.py", "manager")
        first = self.commit("Introduce release gate")
        result = inspect_range(self.root, base, first, lambda _: {}, {"owner"})
        self.assertEqual(result["legacy"], [first])
        self.assertEqual(result["risk"], "review")
        self.write("later.rs", "new")
        target = self.commit("Unreviewed later commit")
        mixed = inspect_range(self.root, base, target, lambda _: {}, {"owner"})
        self.assertEqual(mixed["legacy"], [first])
        self.assertEqual(mixed["direct"], [target])
        with self.assertRaises(ValueError):
            inspect_range(self.root, base, first + "0", lambda _: {}, {"owner"})


if __name__ == "__main__":
    unittest.main()
