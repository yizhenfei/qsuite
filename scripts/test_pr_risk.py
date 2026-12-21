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
                "crates/qsuite-factor-store/src/store/migrate_v24.rs",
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
                "+++ b/crates/qsuite-factor-store/src/tests.rs",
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
        result = self.classify(["scripts/check-invariants.py", "Cargo.toml", "crates/foo/src/lib.rs"], diff)
        anti = result["anti_hack"]
        self.assertTrue(anti["has_findings"])
        self.assertIn("scripts/check-invariants.py", anti["gate_tampering"])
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


if __name__ == "__main__":
    unittest.main()
