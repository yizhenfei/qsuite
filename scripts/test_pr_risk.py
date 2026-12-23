"""Offline unit tests for scripts/check-pr-risk.py."""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).with_name("check-pr-risk.py").resolve()


class PrRiskGateTest(unittest.TestCase):
    def classify(
        self,
        files: list[str],
        diff_text: str = "",
        *,
        audit_path: Path | None = None,
    ) -> dict[str, object]:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            files_path = root / "files.txt"
            diff_path = root / "pr.diff"
            files_path.write_text("\n".join(files) + "\n", encoding="utf-8")
            diff_path.write_text(diff_text, encoding="utf-8")
            cmd = [
                sys.executable,
                str(SCRIPT),
                "--mode",
                "classify",
                "--files-file",
                str(files_path),
                "--diff-file",
                str(diff_path),
            ]
            if audit_path is not None:
                cmd.extend(["--audit-file", str(audit_path)])
            proc = subprocess.run(
                cmd,
                text=True,
                capture_output=True,
                check=True,
                timeout=10,
            )
            return json.loads(proc.stdout)

    def test_classifies_all_four_risk_domains(self) -> None:
        result = self.classify(
            [
                "crates/qsuite-factor-service/src/store/migrate_v24.rs",
                "Dockerfile",
                "crates/qsuite-worker-proto/src/lib.rs",
                "crates/qsuite-factor/src/ts_ops.rs",
            ]
        )
        self.assertEqual(
            result["domains"],
            [
                "schema-migration",
                "container-runtime",
                "protocol-contract",
                "quant-semantics",
            ],
        )

    def test_docs_and_empty_changes_have_no_risk_domains(self) -> None:
        self.assertEqual(self.classify([])["domains"], [])
        self.assertEqual(
            self.classify(["README.md", "docs/design/release-model.md"])["domains"],
            [],
        )

    def test_destructive_ddl_detection_excludes_test_files(self) -> None:
        diff = "\n".join(
            [
                "+++ b/crates/qsuite-factor-service/src/tests.rs",
                "+DROP TABLE old_table;",
                "+++ b/crates/qsuite-jobs/src/store/upgrade.rs",
                "+ALTER TABLE jobs DROP COLUMN legacy_col;",
                "+++ b/docs/notes.md",
                "+DROP DATABASE prod;",
            ]
        )
        result = self.classify(["crates/qsuite-jobs/src/store/upgrade.rs"], diff)
        ddl = result["destructive_ddl"]
        self.assertEqual(len(ddl), 1)
        self.assertEqual(ddl[0]["file"], "crates/qsuite-jobs/src/store/upgrade.rs")
        self.assertEqual(ddl[0]["statement"], "DROP COLUMN")

    def test_gate_tampering_and_allowlist_additions(self) -> None:
        diff = "\n".join(
            [
                "diff --git a/scripts/check-invariants.py b/scripts/check-invariants.py",
                "--- a/scripts/check-invariants.py",
                "+++ b/scripts/check-invariants.py",
                "@@ -10,1 +10,2 @@ IGNORED_TEST_ALLOWLIST: dict[str, str] = {",
                '+    "crates/foo/tests/x.rs::sneaky": "bypass",',
                "diff --git a/Cargo.toml b/Cargo.toml",
                "--- a/Cargo.toml",
                "+++ b/Cargo.toml",
                "@@ -106,2 +106,2 @@ [workspace.lints.rust]",
                '-unsafe_code = "forbid"',
                '+unsafe_code = "allow"',
                "diff --git a/crates/foo/src/lib.rs b/crates/foo/src/lib.rs",
                "--- a/crates/foo/src/lib.rs",
                "+++ b/crates/foo/src/lib.rs",
                "@@ -1,0 +1,1 @@",
                "+#[allow(clippy::too_many_arguments)]",
            ]
        )
        result = self.classify(
            [
                "scripts/check-invariants.py",
                "scripts/classify-ci-changes.py",
                "Cargo.toml",
                "crates/foo/src/lib.rs",
            ],
            diff,
        )
        anti = result["anti_hack"]
        self.assertTrue(anti["has_findings"])
        self.assertIn("scripts/check-invariants.py", anti["gate_tampering"])
        self.assertIn("scripts/classify-ci-changes.py", anti["gate_tampering"])
        self.assertIn("Cargo.toml ([workspace.lints])", anti["gate_tampering"])
        self.assertEqual(len(anti["allowlist_additions"]), 1)
        self.assertEqual(len(anti["unreasoned_clippy_allows"]), 1)

    def test_test_mutation_audit_skips_new_files_and_flags_existing(self) -> None:
        diff = "\n".join(
            [
                "diff --git a/tools/crypto_reconcile/test_crypto_reconcile.py b/tools/crypto_reconcile/test_crypto_reconcile.py",
                "--- a/tools/crypto_reconcile/test_crypto_reconcile.py",
                "+++ b/tools/crypto_reconcile/test_crypto_reconcile.py",
                "@@ -1,5 +1,4 @@",
                "-    def test_old(self):",
                "-        self.assertEqual(a, b)",
                "-        np.testing.assert_allclose(x, y, atol=1e-12)",
                "+        np.testing.assert_allclose(x, y, atol=1e-3)",
                "+    @unittest.skip('flaky')",
                "diff --git a/crates/foo/tests/brand_new.rs b/crates/foo/tests/brand_new.rs",
                "new file mode 100644",
                "--- /dev/null",
                "+++ b/crates/foo/tests/brand_new.rs",
                "@@ -0,0 +1,3 @@",
                "+#[test]",
                "+#[ignore]",
                "+fn fresh() { assert!(1 == 1); }",
            ]
        )
        result = self.classify(
            [
                "tools/crypto_reconcile/test_crypto_reconcile.py",
                "crates/foo/tests/brand_new.rs",
            ],
            diff,
        )
        muts = result["anti_hack"]["test_mutations"]
        self.assertEqual(len(muts), 1)
        entry = muts[0]
        self.assertEqual(entry["file"], "tools/crypto_reconcile/test_crypto_reconcile.py")
        self.assertEqual(len(entry["deleted_tests"]), 1)
        self.assertTrue(entry["net_assert_drop"])
        self.assertIsNotNone(entry["tolerance_changes"])
        self.assertEqual(len(entry["added_skips"]), 1)

    def test_oracle_co_modification_and_audit_comment_rendering(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            audit = Path(tmp) / "audit.md"
            result = self.classify(
                [
                    "crates/qsuite-factor/src/ts_ops.rs",
                    "tools/jq_reconcile/factor_core.py",
                ],
                audit_path=audit,
            )
            self.assertIsNotNone(result["anti_hack"]["oracle_co_modification"])
            text = audit.read_text(encoding="utf-8")
            self.assertIn("<!-- qsuite-anti-hack-audit -->", text)
            self.assertIn("`oracle-co-modification`", text)

            clean_audit = Path(tmp) / "clean.md"
            self.classify(["README.md"], audit_path=clean_audit)
            clean_text = clean_audit.read_text(encoding="utf-8")
            self.assertIn("<!-- qsuite-anti-hack-audit:clean -->", clean_text)

    def test_markdown_summary_written(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            files_path = root / "files.txt"
            summary_path = root / "summary.md"
            files_path.write_text("web/src/api/types.ts\n", encoding="utf-8")
            subprocess.run(
                [
                    sys.executable,
                    str(SCRIPT),
                    "--mode",
                    "classify",
                    "--files-file",
                    str(files_path),
                    "--summary-file",
                    str(summary_path),
                ],
                check=True,
                timeout=10,
            )
            text = summary_path.read_text(encoding="utf-8")
            self.assertIn("`protocol-contract`", text)
            self.assertIn("qworker", text)

    def test_trusted_copy_outside_repo_resolves_cwd_repo_root(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            trusted_dir = base / "trusted"
            trusted_dir.mkdir()
            trusted_script = trusted_dir / "check-pr-risk.py"
            trusted_script.write_text(SCRIPT.read_text(encoding="utf-8"), encoding="utf-8")

            fake_repo = base / "repo"
            fake_repo.mkdir()
            (fake_repo / "Cargo.toml").write_text("[workspace]\n", encoding="utf-8")

            files_path = base / "files.txt"
            files_path.write_text("crates/qsuite-jobs/src/store.rs\n", encoding="utf-8")

            proc = subprocess.run(
                [
                    sys.executable,
                    str(trusted_script),
                    "--mode",
                    "classify",
                    "--files-file",
                    str(files_path),
                ],
                cwd=fake_repo,
                check=True,
                capture_output=True,
                text=True,
                timeout=10,
            )
            payload = json.loads(proc.stdout)
            self.assertIn("schema-migration", payload["domains"])

            probe = subprocess.run(
                [
                    sys.executable,
                    "-c",
                    (
                        "import importlib.util, pathlib, sys; "
                        "p = pathlib.Path(sys.argv[1]); "
                        "spec = importlib.util.spec_from_file_location('cpr', p); "
                        "m = importlib.util.module_from_spec(spec); "
                        "spec.loader.exec_module(m); "
                        "print(m.resolve_repo_root()); "
                        "print(m.resolve_repo_root(pathlib.Path(sys.argv[2])))"
                    ),
                    str(trusted_script),
                    str(base),
                ],
                cwd=fake_repo,
                check=True,
                capture_output=True,
                text=True,
                timeout=10,
            )
            lines = probe.stdout.strip().splitlines()
            self.assertEqual(Path(lines[0]).resolve(), fake_repo.resolve())
            self.assertEqual(Path(lines[1]).resolve(), base.resolve())

    def test_diff_coverage_script_is_gate_tampering(self) -> None:
        result = self.classify(["scripts/check-diff-coverage.py"])
        self.assertIn("scripts/check-diff-coverage.py", result["anti_hack"]["gate_tampering"])

    def test_weak_test_assertions_and_unwrap_inflation_probes(self) -> None:
        diff = "\n".join(
            [
                "diff --git a/crates/foo/src/lib.rs b/crates/foo/src/lib.rs",
                "--- a/crates/foo/src/lib.rs",
                "+++ b/crates/foo/src/lib.rs",
                "@@ -1,3 +1,5 @@",
                "-pub fn parse(s: &str) -> Option<i32> { s.parse().ok() }",
                "+pub fn parse(s: &str) -> i32 {",
                "+    let x = s.parse().unwrap();",
                '+    Some(x).expect("ok")',
                "+}",
                "@@ -20,0 +23,12 @@ #[cfg(test)]",
                "+#[test]",
                "+fn weak_ok() {",
                "+    let res = parse(\"1\");",
                "+    let _ = res;",
                "+}",
                "+#[test]",
                "+fn weak_is_ok() {",
                "+    assert!(run().is_ok());",
                "+}",
                "+#[test]",
                "+fn strong_cmp() {",
                "+    assert!(items().len() == 3);",
                "+}",
                "diff --git a/crates/foo/src/bar.rs b/crates/foo/src/bar.rs",
                "--- a/crates/foo/src/bar.rs",
                "+++ b/crates/foo/src/bar.rs",
                "@@ -1,2 +1,2 @@",
                "-let a = x.unwrap();",
                "+let a = x.expect(\"valid\");",
                "diff --git a/crates/foo/tests/it.rs b/crates/foo/tests/it.rs",
                "--- a/crates/foo/tests/it.rs",
                "+++ b/crates/foo/tests/it.rs",
                "@@ -1,0 +1,4 @@",
                "+#[test]",
                "+fn test_file_unwrap() {",
                "+    assert_eq!(run().unwrap(), 42);",
                "+}",
            ]
        )
        with tempfile.TemporaryDirectory() as tmp:
            audit = Path(tmp) / "audit.md"
            result = self.classify(
                ["crates/foo/src/lib.rs", "crates/foo/src/bar.rs", "crates/foo/tests/it.rs"],
                diff,
                audit_path=audit,
            )
            anti = result["anti_hack"]
            self.assertTrue(anti["has_findings"])
            weak_names = [item["test"] for item in anti["weak_test_assertions"]]
            self.assertEqual(weak_names, ["weak_ok", "weak_is_ok"])
            inflation = anti["unwrap_inflation"]
            self.assertEqual(len(inflation), 1)
            self.assertEqual(inflation[0]["file"], "crates/foo/src/lib.rs")
            self.assertEqual(inflation[0]["delta"], 2)
            md = audit.read_text(encoding="utf-8")
            self.assertIn("`weak-test-assertions`", md)
            self.assertIn("`unwrap-inflation`", md)


if __name__ == "__main__":
    unittest.main()
