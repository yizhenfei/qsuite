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

    def test_repro_base_ref_supports_dev_and_defaults_to_main(self) -> None:
        hits_10_8 = {i: (1 if i <= 8 else 0) for i in range(1, 11)}
        res_fail = COV.evaluate_diff_coverage(
            {"crates/a/src/lib.rs": set(range(1, 11))},
            {"crates/a/src/lib.rs": hits_10_8},
        )
        self.assertEqual(COV.resolve_repro_base_ref("dev"), "origin/dev")
        self.assertEqual(COV.resolve_repro_base_ref("origin/dev"), "origin/dev")
        md_dev = COV.render_markdown(res_fail, base_ref="origin/dev")
        self.assertIn("./scripts/qa-check.sh diff-cov origin/dev", md_dev)

        old = COV.os.environ.get("GITHUB_BASE_REF")
        try:
            COV.os.environ["GITHUB_BASE_REF"] = "dev"
            self.assertEqual(COV.resolve_repro_base_ref(None), "origin/dev")
            COV.os.environ.pop("GITHUB_BASE_REF", None)
            self.assertEqual(COV.resolve_repro_base_ref(None), "origin/main")
        finally:
            if old is None:
                COV.os.environ.pop("GITHUB_BASE_REF", None)
            else:
                COV.os.environ["GITHUB_BASE_REF"] = old

    def _init_diverged_dev_main_repo(self, tmp: Path) -> tuple[Path, Path]:
        env = {k: v for k, v in COV.os.environ.items() if not k.startswith("GIT_")}
        origin = tmp / "origin.git"
        repo = tmp / "repo"
        subprocess.run(["git", "init", "--bare", "-q", str(origin)], check=True, env=env)
        subprocess.run(["git", "init", "-q", "-b", "main", str(repo)], check=True, env=env)
        subprocess.run(["git", "-C", str(repo), "config", "user.name", "Test"], check=True, env=env)
        subprocess.run(
            ["git", "-C", str(repo), "config", "user.email", "test@example.com"],
            check=True,
            env=env,
        )
        subprocess.run(["git", "-C", str(repo), "remote", "add", "origin", str(origin)], check=True, env=env)

        (repo / "Cargo.toml").write_text("[workspace]\n", encoding="utf-8")
        src = repo / "crates/demo/src/lib.rs"
        src.parent.mkdir(parents=True)
        src.write_text("pub fn base() -> i32 { 0 }\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(repo), "add", "."], check=True, env=env)
        subprocess.run(["git", "-C", str(repo), "commit", "-q", "-m", "base"], check=True, env=env)
        subprocess.run(["git", "-C", str(repo), "push", "-q", "-u", "origin", "main"], check=True, env=env)

        # Create diverged origin/dev with 10 uncovered lines that belong to dev, not the feature PR.
        subprocess.run(["git", "-C", str(repo), "checkout", "-q", "-b", "dev"], check=True, env=env)
        dev_only = repo / "crates/demo/src/dev_only.rs"
        dev_only.write_text(
            "\n".join(f"pub fn d{i}() -> i32 {{ {i} }}" for i in range(1, 11)) + "\n",
            encoding="utf-8",
        )
        subprocess.run(["git", "-C", str(repo), "add", "."], check=True, env=env)
        subprocess.run(["git", "-C", str(repo), "commit", "-q", "-m", "dev commit"], check=True, env=env)
        subprocess.run(["git", "-C", str(repo), "push", "-q", "-u", "origin", "dev"], check=True, env=env)

        # Branch feature from origin/dev and push it so @{upstream} is origin/feat/demo (not origin/dev).
        subprocess.run(["git", "-C", str(repo), "checkout", "-q", "-b", "feat/demo", "origin/dev"], check=True, env=env)
        feat = repo / "crates/demo/src/feat.rs"
        feat.write_text(
            "\n".join(f"pub fn f{i}() -> i32 {{ {i} }}" for i in range(1, 11)) + "\n",
            encoding="utf-8",
        )
        subprocess.run(["git", "-C", str(repo), "add", "."], check=True, env=env)
        subprocess.run(["git", "-C", str(repo), "commit", "-q", "-m", "feat commit"], check=True, env=env)
        subprocess.run(["git", "-C", str(repo), "push", "-q", "-u", "origin", "feat/demo"], check=True, env=env)
        return repo, feat

    def test_diverged_dev_branch_resolves_and_scores_against_origin_dev_vs_origin_main(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            repo, feat = self._init_diverged_dev_main_repo(base)

            # Even after pushing feat/demo (upstream=origin/feat/demo), auto-resolution must pick origin/dev.
            self.assertEqual(COV.resolve_base_ref(repo, env={}), "origin/dev")
            self.assertEqual(
                COV.resolve_base_ref(repo, env={"GITHUB_BASE_REF": "dev"}),
                "origin/dev",
            )
            self.assertEqual(
                COV.resolve_base_ref(repo, env={"QSUITE_BASE_REF": "origin/main"}),
                "origin/main",
            )

            # LCOV covers all 10 lines of feat.rs (100%) and 0/10 lines of dev_only.rs.
            lcov_file = base / "cov.lcov"
            lcov_file.write_text(
                "\n".join(
                    [
                        f"SF:{feat}",
                        *[f"DA:{i},1" for i in range(1, 11)],
                        "end_of_record",
                        f"SF:{repo / 'crates/demo/src/dev_only.rs'}",
                        *[f"DA:{i},0" for i in range(1, 11)],
                        "end_of_record",
                    ]
                )
                + "\n",
                encoding="utf-8",
            )

            # Against origin/dev: only feat.rs counts -> 10/10 = 100% PASS.
            out_dev = base / "dev.json"
            proc_dev = subprocess.run(
                [
                    sys.executable,
                    str(SCRIPT),
                    "--mode",
                    "check",
                    "--repo-root",
                    str(repo),
                    "--git-base",
                    "origin/dev",
                    "--lcov-file",
                    str(lcov_file),
                    "--json-out",
                    str(out_dev),
                ],
                capture_output=True,
                text=True,
                check=False,
                timeout=15,
            )
            self.assertEqual(proc_dev.returncode, 0, proc_dev.stdout + proc_dev.stderr)
            dev_payload = json.loads(out_dev.read_text(encoding="utf-8"))
            self.assertEqual(dev_payload["status"], "pass")
            self.assertEqual(dev_payload["covered_lines"], 10)
            self.assertEqual(dev_payload["executable_lines"], 10)

            # Against origin/main: both dev_only.rs and feat.rs count -> 10/20 = 50% FAIL.
            out_main = base / "main.json"
            proc_main = subprocess.run(
                [
                    sys.executable,
                    str(SCRIPT),
                    "--mode",
                    "check",
                    "--repo-root",
                    str(repo),
                    "--git-base",
                    "origin/main",
                    "--lcov-file",
                    str(lcov_file),
                    "--json-out",
                    str(out_main),
                ],
                capture_output=True,
                text=True,
                check=False,
                timeout=15,
            )
            self.assertEqual(proc_main.returncode, 1, proc_main.stdout + proc_main.stderr)
            main_payload = json.loads(out_main.read_text(encoding="utf-8"))
            self.assertEqual(main_payload["status"], "fail")
            self.assertEqual(main_payload["covered_lines"], 10)
            self.assertEqual(main_payload["executable_lines"], 20)
            self.assertIn("./scripts/qa-check.sh diff-cov origin/main", proc_main.stdout)

    def test_git_diff_failure_and_missing_files_fail_closed_unlike_real_empty_diff(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            repo, _ = self._init_diverged_dev_main_repo(base)
            lcov_file = base / "cov.lcov"
            lcov_file.write_text("", encoding="utf-8")

            # 1. Nonexistent git base ref must fail closed (NEVER exempt_zero exit 0).
            bad_ref = subprocess.run(
                [
                    sys.executable,
                    str(SCRIPT),
                    "--mode",
                    "check",
                    "--repo-root",
                    str(repo),
                    "--git-base",
                    "origin/does-not-exist",
                    "--lcov-file",
                    str(lcov_file),
                ],
                capture_output=True,
                text=True,
                check=False,
                timeout=15,
            )
            self.assertNotEqual(bad_ref.returncode, 0)
            self.assertIn("does not exist", bad_ref.stderr)

            # 2. Missing --diff-file must fail closed (NEVER silently read as empty diff).
            missing_diff = subprocess.run(
                [
                    sys.executable,
                    str(SCRIPT),
                    "--mode",
                    "check",
                    "--repo-root",
                    str(repo),
                    "--diff-file",
                    str(base / "no-such.diff"),
                    "--lcov-file",
                    str(lcov_file),
                ],
                capture_output=True,
                text=True,
                check=False,
                timeout=15,
            )
            self.assertNotEqual(missing_diff.returncode, 0)
            self.assertIn("does not exist", missing_diff.stderr)

            # 3. Real empty diff (HEAD vs HEAD, git exits 0 with empty stdout) cleanly returns exempt_zero.
            empty_json = base / "empty.json"
            real_empty = subprocess.run(
                [
                    sys.executable,
                    str(SCRIPT),
                    "--mode",
                    "check",
                    "--repo-root",
                    str(repo),
                    "--git-base",
                    "HEAD",
                    "--lcov-file",
                    str(lcov_file),
                    "--json-out",
                    str(empty_json),
                ],
                capture_output=True,
                text=True,
                check=False,
                timeout=15,
            )
            self.assertEqual(real_empty.returncode, 0, real_empty.stderr)
            self.assertEqual(json.loads(empty_json.read_text(encoding="utf-8"))["status"], "exempt_zero")

            # 4. Non-empty non-unified-diff payload (e.g. 44-byte banner/error text) must fail closed.
            junk_diff = base / "junk.diff"
            junk_diff.write_text("not a valid unified diff payload 44 bytes!!\n", encoding="utf-8")
            self.assertEqual(len(junk_diff.read_bytes()), 44)
            bad_body = subprocess.run(
                [
                    sys.executable,
                    str(SCRIPT),
                    "--mode",
                    "check",
                    "--repo-root",
                    str(repo),
                    "--diff-file",
                    str(junk_diff),
                    "--lcov-file",
                    str(lcov_file),
                ],
                capture_output=True,
                text=True,
                check=False,
                timeout=15,
            )
            self.assertNotEqual(bad_body.returncode, 0)
            self.assertIn("not a valid unified diff", bad_body.stderr)
            with self.assertRaises(ValueError):
                COV.validate_unified_diff("not a valid unified diff payload 44 bytes!!\n")


if __name__ == "__main__":
    unittest.main()
