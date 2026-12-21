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
    def classify(self, files: list[str], diff_text: str = "") -> dict[str, object]:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            files_path = root / "files.txt"
            diff_path = root / "pr.diff"
            files_path.write_text("\n".join(files) + "\n", encoding="utf-8")
            diff_path.write_text(diff_text, encoding="utf-8")
            proc = subprocess.run(
                [
                    sys.executable,
                    str(SCRIPT),
                    "--mode",
                    "classify",
                    "--files-file",
                    str(files_path),
                    "--diff-file",
                    str(diff_path),
                ],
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
