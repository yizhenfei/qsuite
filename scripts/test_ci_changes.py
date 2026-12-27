"""Offline unit tests for scripts/classify-ci-changes.py."""

from __future__ import annotations

import importlib.util
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any

SCRIPT = Path(__file__).with_name("classify-ci-changes.py").resolve()


def _load_classifier() -> Any:
    spec = importlib.util.spec_from_file_location("classify_ci_changes", SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


CLASSIFIER = _load_classifier()


class ClassifyCiChangesTest(unittest.TestCase):
    def _assert_flags(
        self,
        result: dict[str, Any],
        *,
        docs_only: bool,
        run_rust: bool,
        run_web: bool,
        run_reconcile: bool,
    ) -> None:
        self.assertEqual(
            {
                "docs_only": result["docs_only"],
                "run_rust": result["run_rust"],
                "run_web": result["run_web"],
                "run_reconcile": result["run_reconcile"],
            },
            {
                "docs_only": docs_only,
                "run_rust": run_rust,
                "run_web": run_web,
                "run_reconcile": run_reconcile,
            },
        )

    def test_non_pr_event_runs_full_ci(self) -> None:
        result = CLASSIFIER.classify_changes(["README.md"], event_name="push")
        self._assert_flags(
            result, docs_only=False, run_rust=True, run_web=True, run_reconcile=True
        )

    def test_empty_file_list_fails_closed(self) -> None:
        result = CLASSIFIER.classify_changes(["", "   \n"])
        self._assert_flags(
            result, docs_only=False, run_rust=True, run_web=True, run_reconcile=True
        )

    def test_docs_only_skips_heavy_jobs(self) -> None:
        result = CLASSIFIER.classify_changes(
            [
                "docs/design/release-model.md",
                "./README.md",
                "LICENSE",
                ".github/ISSUE_TEMPLATE/bug_report.yml",
            ]
        )
        self._assert_flags(
            result, docs_only=True, run_rust=False, run_web=False, run_reconcile=False
        )

    def test_pure_web_ui_runs_only_web(self) -> None:
        result = CLASSIFIER.classify_changes(["web/src/pages/BacktestPage.tsx"])
        self._assert_flags(
            result, docs_only=False, run_rust=False, run_web=True, run_reconcile=False
        )

    def test_web_api_types_also_triggers_rust_contract_test(self) -> None:
        result = CLASSIFIER.classify_changes(["web/src/api/types.ts"])
        self._assert_flags(
            result, docs_only=False, run_rust=True, run_web=True, run_reconcile=False
        )

    def test_pure_tools_runs_only_reconcile(self) -> None:
        result = CLASSIFIER.classify_changes(
            ["tools/crypto_reconcile/test_crypto_reconcile.py"]
        )
        self._assert_flags(
            result, docs_only=False, run_rust=False, run_web=False, run_reconcile=True
        )

    def test_nightly_and_deploy_scripts_run_static_only(self) -> None:
        for path in (
            ".github/workflows/nightly.yml",
            ".github/workflows/sync-main-to-dev.yml",
            "scripts/sync-main-to-dev.py",
            "scripts/test_sync_main_to_dev.py",
            "scripts/deploy-prod.sh",
            "scripts/check-pr-risk.py",
            ".cargo/mutants.toml",
            ".githooks/pre-commit",
            ".agents/skills/qsuite-prod-ops/helper.py",
        ):
            with self.subTest(path=path):
                result = CLASSIFIER.classify_changes([path])
                self._assert_flags(
                    result,
                    docs_only=False,
                    run_rust=False,
                    run_web=False,
                    run_reconcile=False,
                )

    def test_mixed_web_and_non_quant_rust(self) -> None:
        result = CLASSIFIER.classify_changes(
            ["web/src/App.tsx", "crates/qsuite-jobs/src/workflow.rs"]
        )
        self._assert_flags(
            result, docs_only=False, run_rust=True, run_web=True, run_reconcile=False
        )

    def test_quant_crate_triggers_rust_and_reconcile(self) -> None:
        result = CLASSIFIER.classify_changes(["crates/qsuite-backtest/src/account.rs"])
        self._assert_flags(
            result, docs_only=False, run_rust=True, run_web=False, run_reconcile=True
        )

    def test_http_api_triggers_rust_and_web(self) -> None:
        for path in (
            "bins/qsuited/src/http.rs",
            "bins/qsuited/src/http/research.rs",
            "crates/qsuite-jobs/src/manager/control.rs",
            "crates/qsuite-worker-proto/src/lib.rs",
        ):
            with self.subTest(path=path):
                result = CLASSIFIER.classify_changes([path])
                self._assert_flags(
                    result,
                    docs_only=False,
                    run_rust=True,
                    run_web=True,
                    run_reconcile=False,
                )

    def test_ci_meta_files_run_all_suites(self) -> None:
        for path in (
            ".github/workflows/ci.yml",
            "scripts/qa-check.sh",
            "scripts/classify-ci-changes.py",
        ):
            with self.subTest(path=path):
                result = CLASSIFIER.classify_changes([path])
                self._assert_flags(
                    result,
                    docs_only=False,
                    run_rust=True,
                    run_web=True,
                    run_reconcile=True,
                )

    def test_unknown_root_and_build_files_force_rust(self) -> None:
        for path in ("foo.txt", "Dockerfile", "Cargo.toml", "scripts/check-diff-coverage.py"):
            with self.subTest(path=path):
                result = CLASSIFIER.classify_changes([path])
                self._assert_flags(
                    result,
                    docs_only=False,
                    run_rust=True,
                    run_web=False,
                    run_reconcile=False,
                )

    def test_cli_files_file_and_github_output(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            files_path = root / "files.txt"
            output_path = root / "github_output.txt"
            files_path.write_text("web/src/components/Table.tsx\n", encoding="utf-8")

            proc = subprocess.run(
                [
                    sys.executable,
                    str(SCRIPT),
                    "--event",
                    "pull_request",
                    "--files-file",
                    str(files_path),
                    "--github-output",
                    str(output_path),
                ],
                check=True,
                capture_output=True,
                text=True,
                timeout=10,
            )
            payload = json.loads(proc.stdout)
            self._assert_flags(
                payload,
                docs_only=False,
                run_rust=False,
                run_web=True,
                run_reconcile=False,
            )
            self.assertEqual(
                output_path.read_text(encoding="utf-8"),
                "docs_only=false\nrun_rust=false\nrun_web=true\nrun_reconcile=false\n",
            )


if __name__ == "__main__":
    unittest.main()
