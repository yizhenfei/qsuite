"""Offline unit tests for scripts/check-diff-coverage.py."""

from __future__ import annotations

import importlib.util
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any

SCRIPT = Path(__file__).with_name("check-diff-coverage.py").resolve()


def _load_module() -> Any:
    spec = importlib.util.spec_from_file_location("check_diff_coverage", SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


COV = _load_module()


class DiffCoverageTest(unittest.TestCase):
    def test_is_rust_prod_file_filters_tests_and_non_rust(self) -> None:
        for path in (
            "crates/qsuite-core/src/lib.rs",
            "./crates/qsuite-jobs/src/manager/control.rs",
            "bins/qsuited/src/http.rs",
            "bins/qworker/src/main.rs",
        ):
            with self.subTest(prod=path):
                self.assertTrue(COV.is_rust_prod_file(path))

        for path in (
            "crates/qsuite-core/tests/proptest_core.rs",
            "crates/qsuite-factor/src/tests.rs",
            "crates/qsuite-jobs/src/manager_tests.rs",
            "bins/qsuited/tests/http.rs",
            "examples/etf-momentum/src/lib.rs",
            "web/src/App.tsx",
            "scripts/check-diff-coverage.py",
        ):
            with self.subTest(excluded=path):
                self.assertFalse(COV.is_rust_prod_file(path))

    def test_cfg_test_lines_handles_raw_byte_strings_and_nested_blocks(self) -> None:
        source = "\n".join(
            [
                "pub fn prod(a: i32) -> i32 {",  # 1
                "    a + 1",  # 2
                "}",  # 3
                "#[cfg(test)]",  # 4
                "mod tests {",  # 5
                "    #[test]",  # 6
                "    fn parses_json() {",  # 7
                '        let raw = br#"{"k": 1}"#;',  # 8
                "        assert_eq!(raw.len(), 8);",  # 9
                "    }",  # 10
                "}",  # 11
                "pub fn after_tests() -> i32 { 2 }",  # 12
                "#[cfg(test)]",  # 13
                "fn test_only_helper() {",  # 14
                "    let _ = 1;",  # 15
                "}",  # 16
                "#[cfg(test)]",  # 17
                "mod external_tests;",  # 18
                "pub fn end_fn() -> i32 { 3 }",  # 19
            ]
        )
        excluded = COV.cfg_test_lines(source)
        self.assertEqual(excluded, set(range(4, 12)) | set(range(13, 19)))
        self.assertNotIn(1, excluded)
        self.assertNotIn(12, excluded)
        self.assertNotIn(19, excluded)

    def test_parse_added_lines_supports_u0_and_context_diffs_and_strips_cfg_test(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            target = root / "crates/demo/src/lib.rs"
            target.parent.mkdir(parents=True)
            target.write_text(
                "\n".join(
                    [
                        "pub fn a() -> i32 {",  # 1
                        "    1",  # 2
                        "}",  # 3
                        "pub fn b() -> i32 {",  # 4
                        "    2",  # 5
                        "}",  # 6
                        "#[cfg(test)]",  # 7
                        "mod tests {",  # 8
                        "    #[test]",  # 9
                        "    fn t() { assert_eq!(a(), 1); }",  # 10
                        "}",  # 11
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            diff_u0 = "\n".join(
                [
                    "diff --git a/crates/demo/src/lib.rs b/crates/demo/src/lib.rs",
                    "--- a/crates/demo/src/lib.rs",
                    "+++ b/crates/demo/src/lib.rs",
                    "@@ -1,0 +2,1 @@",
                    "+    1",
                    "@@ -8,0 +10,1 @@",
                    "+    fn t() { assert_eq!(a(), 1); }",
                    "diff --git a/crates/demo/tests/it.rs b/crates/demo/tests/it.rs",
                    "+++ b/crates/demo/tests/it.rs",
                    "@@ -0,0 +1,2 @@",
                    "+#[test]",
                    "+fn ignored() {}",
                ]
            )
            self.assertEqual(
                COV.parse_added_lines(diff_u0, repo_root=root),
                {"crates/demo/src/lib.rs": {2}},
            )

            diff_ctx = "\n".join(
                [
                    "diff --git a/crates/demo/src/lib.rs b/crates/demo/src/lib.rs",
                    "--- a/crates/demo/src/lib.rs",
                    "+++ b/crates/demo/src/lib.rs",
                    "@@ -1,6 +1,6 @@",
                    " pub fn a() -> i32 {",
                    "-    0",
                    "+    1",
                    " }",
                    " pub fn b() -> i32 {",
                    "     2",
                    "+    // comment",
                ]
            )
            self.assertEqual(
                COV.parse_added_lines(diff_ctx, repo_root=root),
                {"crates/demo/src/lib.rs": {2, 6}},
            )

    def test_parse_lcov_normalizes_paths_and_sums_hits(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            lcov_text = "\n".join(
                [
                    "TN:",
                    f"SF:{root}/crates/demo/src/lib.rs",
                    "DA:2,1",
                    "DA:5,0",
                    "end_of_record",
                    "SF:./crates/demo/src/lib.rs",
                    "DA:2,3",
                    "DA:5,2",
                    "end_of_record",
                    "SF:/other/checkout/bins/qsuited/src/main.rs",
                    "DA:10,0,abc",
                    "end_of_record",
                ]
            )
            parsed = COV.parse_lcov(lcov_text, root)
            self.assertEqual(
                parsed,
                {
                    "crates/demo/src/lib.rs": {2: 4, 5: 2},
                    "bins/qsuited/src/main.rs": {10: 0},
                },
            )

    def test_evaluate_diff_coverage_thresholds_and_exemptions(self) -> None:
        # 0 executable lines -> exempt_zero
        res_zero = COV.evaluate_diff_coverage(
            {"crates/a/src/lib.rs": {1, 2}},
            {"crates/a/src/lib.rs": {10: 1}},
        )
        self.assertEqual(res_zero["status"], "exempt_zero")
        self.assertTrue(res_zero["passed"])

        # < 10 executable lines -> exempt_small even at 50%
        res_small = COV.evaluate_diff_coverage(
            {"crates/a/src/lib.rs": set(range(1, 7))},
            {"crates/a/src/lib.rs": {1: 1, 2: 1, 3: 1, 4: 0, 5: 0, 6: 0}},
            min_percent=90.0,
            min_lines=10,
        )
        self.assertEqual(res_small["status"], "exempt_small")
        self.assertTrue(res_small["passed"])
        self.assertEqual(res_small["percent"], 50.0)

        # 10 lines, 8 covered (80.0%) -> fail
        hits_10_8 = {i: (1 if i <= 8 else 0) for i in range(1, 11)}
        res_fail = COV.evaluate_diff_coverage(
            {"crates/a/src/lib.rs": set(range(1, 11))},
            {"crates/a/src/lib.rs": hits_10_8},
        )
        self.assertEqual(res_fail["status"], "fail")
        self.assertFalse(res_fail["passed"])
        self.assertEqual(res_fail["percent"], 80.0)
        md_fail = COV.render_markdown(res_fail)
        self.assertIn("<!-- qsuite-diff-coverage -->", md_fail)
        self.assertIn("FAIL", md_fail)
        self.assertIn("9-10", md_fail)

        # 10 lines, 9 covered (90.0%) -> pass
        hits_10_9 = {i: (1 if i <= 9 else 0) for i in range(1, 11)}
        res_pass = COV.evaluate_diff_coverage(
            {"crates/a/src/lib.rs": set(range(1, 11))},
            {"crates/a/src/lib.rs": hits_10_9},
        )
        self.assertEqual(res_pass["status"], "pass")
        self.assertTrue(res_pass["passed"])
        self.assertEqual(res_pass["percent"], 90.0)

        # 20 lines: 17 covered (85%) fails, 18 covered (90%) passes
        hits_20_17 = {i: (1 if i <= 17 else 0) for i in range(1, 21)}
        hits_20_18 = {i: (1 if i <= 18 else 0) for i in range(1, 21)}
        self.assertFalse(
            COV.evaluate_diff_coverage(
                {"crates/a/src/lib.rs": set(range(1, 21))},
                {"crates/a/src/lib.rs": hits_20_17},
            )["passed"]
        )
        self.assertTrue(
            COV.evaluate_diff_coverage(
                {"crates/a/src/lib.rs": set(range(1, 21))},
                {"crates/a/src/lib.rs": hits_20_18},
            )["passed"]
        )

    def test_evaluate_surfaces_uninstrumented_files(self) -> None:
        res = COV.evaluate_diff_coverage(
            {"crates/a/src/dead_mod.rs": {1, 2, 3}},
            {},
        )
        self.assertEqual(res["status"], "exempt_zero")
        self.assertEqual(len(res["uninstrumented_files"]), 1)
        md = COV.render_markdown(res)
        self.assertIn("Uninstrumented Changed Files", md)
        self.assertIn("dead_mod.rs", md)

    def test_resolve_packages_from_metadata(self) -> None:
        metadata = {
            "workspace_root": "/repo",
            "workspace_members": ["id-a", "id-b", "id-jobs"],
            "packages": [
                {
                    "id": "id-a",
                    "name": "pkg-a",
                    "manifest_path": "/repo/crates/pkg-a/Cargo.toml",
                    "dependencies": [],
                },
                {
                    "id": "id-b",
                    "name": "pkg-b",
                    "manifest_path": "/repo/crates/pkg-b/Cargo.toml",
                    "dependencies": [{"name": "pkg-a"}],
                },
                {
                    "id": "id-jobs",
                    "name": "qsuite-jobs",
                    "manifest_path": "/repo/crates/qsuite-jobs/Cargo.toml",
                    "dependencies": [],
                },
            ],
        }
        empty = COV.resolve_packages_from_metadata(["README.md", "crates/pkg-a/tests/t.rs"], metadata)
        self.assertFalse(empty["has_prod_rust"])

        targeted = COV.resolve_packages_from_metadata(["crates/pkg-a/src/lib.rs"], metadata)
        self.assertTrue(targeted["has_prod_rust"])
        self.assertEqual(targeted["changed_packages"], ["pkg-a"])
        self.assertEqual(targeted["test_packages"], ["pkg-a", "pkg-b"])
        self.assertFalse(targeted["workspace"])
        self.assertFalse(targeted["needs_qworker"])

        qw = COV.resolve_packages_from_metadata(["crates/qsuite-jobs/src/lib.rs"], metadata)
        self.assertTrue(qw["needs_qworker"])

        many_pkgs = [
            {
                "id": f"id-{i}",
                "name": f"pkg-{i}",
                "manifest_path": f"/repo/crates/pkg-{i}/Cargo.toml",
                "dependencies": ([] if i == 0 else [{"name": "pkg-0"}]),
            }
            for i in range(12)
        ]
        ws_meta = {
            "workspace_root": "/repo",
            "workspace_members": [p["id"] for p in many_pkgs],
            "packages": many_pkgs,
        }
        ws_plan = COV.resolve_packages_from_metadata(["crates/pkg-0/src/lib.rs"], ws_meta)
        self.assertTrue(ws_plan["workspace"])
        self.assertTrue(ws_plan["needs_qworker"])

    def test_format_line_ranges(self) -> None:
        self.assertEqual(COV.format_line_ranges([]), "—")
        self.assertEqual(COV.format_line_ranges([10, 2, 1, 3, 7, 9]), "1-3, 7, 9-10")
        many = [i * 2 for i in range(15)]
        self.assertIn("(+3 more)", COV.format_line_ranges(many, max_ranges=12))

    def test_trusted_copy_outside_repo_resolves_cwd_repo_root(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            trusted_dir = base / "trusted"
            trusted_dir.mkdir()
            trusted_script = trusted_dir / "check-diff-coverage.py"
            trusted_script.write_text(SCRIPT.read_text(encoding="utf-8"), encoding="utf-8")

            fake_repo = base / "repo"
            src = fake_repo / "crates/demo/src/lib.rs"
            src.parent.mkdir(parents=True)
            (fake_repo / "Cargo.toml").write_text("[workspace]\n", encoding="utf-8")
            src.write_text("\n".join(f"let x{i} = {i};" for i in range(1, 13)) + "\n", encoding="utf-8")

            diff_file = base / "pr.diff"
            diff_file.write_text(
                "\n".join(
                    [
                        "diff --git a/crates/demo/src/lib.rs b/crates/demo/src/lib.rs",
                        "+++ b/crates/demo/src/lib.rs",
                        "@@ -0,0 +1,10 @@",
                        *[f"+let x{i} = {i};" for i in range(1, 11)],
                    ]
                ),
                encoding="utf-8",
            )
            lcov_file = base / "cov.lcov"
            lcov_file.write_text(
                "\n".join(
                    [
                        f"SF:{src}",
                        *[f"DA:{i},{1 if i <= 9 else 0}" for i in range(1, 11)],
                        "end_of_record",
                    ]
                ),
                encoding="utf-8",
            )
            json_out = base / "out.json"
            proc = subprocess.run(
                [
                    sys.executable,
                    str(trusted_script),
                    "--mode",
                    "check",
                    "--diff-file",
                    str(diff_file),
                    "--lcov-file",
                    str(lcov_file),
                    "--min-percent",
                    "90.0",
                    "--min-lines",
                    "10",
                    "--json-out",
                    str(json_out),
                ],
                cwd=fake_repo,
                check=True,
                capture_output=True,
                text=True,
                timeout=10,
            )
            self.assertIn("PASS", proc.stdout)
            payload = json.loads(json_out.read_text(encoding="utf-8"))
            self.assertEqual(payload["status"], "pass")
            self.assertEqual(payload["percent"], 90.0)


if __name__ == "__main__":
    unittest.main()
