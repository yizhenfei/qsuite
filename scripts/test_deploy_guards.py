"""Offline deployment guard regressions. No real deployment command is executed."""

from __future__ import annotations

import base64
import json
import os
import shlex
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
HELPER = SCRIPTS / "deploy_prod_helper.py"


def _clean_git_env() -> dict[str, str]:
    return {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}


class DeployGuardsTest(unittest.TestCase):
    def run_bash(self, source: str, env: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
        # Use a file so BASH_SOURCE resolves exactly as it does in the real entry point.
        with tempfile.TemporaryDirectory() as tmp:
            script = Path(tmp) / "scripts" / "guard.sh"
            script.parent.mkdir()
            script.write_text(source, encoding="utf-8")
            return subprocess.run(
                ["/bin/bash", str(script)],
                cwd=tmp,
                text=True,
                capture_output=True,
                env={"PATH": os.environ["PATH"], **(env or {})},
                check=False,
                timeout=10,
            )

    def run_helper(self, *args: str, stdin_text: str = "") -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [sys.executable, str(HELPER), *args],
            input=stdin_text,
            text=True,
            capture_output=True,
            check=False,
            timeout=10,
        )

    def production_guard(self, status: tuple[str, int], allow: int = 0) -> subprocess.CompletedProcess[str]:
        source = (SCRIPTS / "deploy-prod.sh").read_text(encoding="utf-8")
        self.assertIn("\nBUILD_SHA=", source)
        block = source.split('DIRTY_SUFFIX=""', 1)[1].split("\nBUILD_SHA=", 1)[0]
        return self.run_bash(
            "set -euo pipefail\n"
            'fail() { printf "%s\\n" "$*" >&2; exit 1; }\n'
            'git() { printf "%s" "$FAKE_STATUS"; return "$FAKE_EXIT"; }\n'
            'DIRTY_SUFFIX=""\n' + block + '\nprintf "accepted:%s\\n" "$DIRTY_SUFFIX"\n',
            {
                "FAKE_STATUS": status[0],
                "FAKE_EXIT": str(status[1]),
                "ALLOW_DIRTY": str(allow),
            },
        )

    def test_production_rejects_failed_status_even_with_partial_output(self) -> None:
        for output in ("", " M file\n"):
            for allow in (0, 1):
                with self.subTest(output=output, allow=allow):
                    result = self.production_guard((output, 128), allow)
                    self.assertNotEqual(result.returncode, 0)
                    self.assertNotIn("accepted:", result.stdout)

    def test_production_clean_and_dirty_permissions(self) -> None:
        self.assertEqual(self.production_guard(("", 0)).stdout, "accepted:\n")
        self.assertNotEqual(self.production_guard((" M file\n", 0)).returncode, 0)
        result = self.production_guard((" M file\n", 0), 1)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout, "accepted:-dirty\n")

    def test_deploy_prod_cli_flag_guards(self) -> None:
        script = SCRIPTS / "deploy-prod.sh"
        cases = [
            (["--allow-dirty"], "--allow-dirty 仅允许与 --build-only 联用"),
            (["--after-db-restore"], "--after-db-restore 仅允许与 --rollback 联用"),
            (["--rollback-target", "1" * 64], "仅允许与 --rollback 联用"),
            (["--verified-backup", "/data/qsuite/backups/pre.db"], "--verified-backup 仅允许与 --rollback --after-db-restore 联用"),
            (["--rollback", "--verified-backup", "/data/qsuite/backups/pre.db"], "--verified-backup 仅允许与 --rollback --after-db-restore 联用"),
            (["--status", "--rollback"], "不能同时指定"),
            (["--status", "--build-only"], "不能同时指定"),
            (["--health-timeout", "0"], "--health-timeout 必须为正整数"),
            (["--health-timeout", "-5"], "--health-timeout 必须为正整数"),
            (["--health-timeout", "abc"], "--health-timeout 必须为正整数"),
        ]
        for args, marker in cases:
            with self.subTest(args=args):
                proc = subprocess.run(
                    ["/bin/bash", str(script), *args],
                    text=True,
                    capture_output=True,
                    check=False,
                    timeout=10,
                )
                self.assertNotEqual(proc.returncode, 0)
                self.assertIn(marker, proc.stderr)

    def test_first_parent_check_rejects_merged_branch_intermediate_commit(self) -> None:
        env = _clean_git_env()
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            subprocess.run(["git", "init", "-q", "-b", "main", str(repo)], check=True, env=env)
            subprocess.run(["git", "-C", str(repo), "config", "user.name", "Test"], check=True, env=env)
            subprocess.run(["git", "-C", str(repo), "config", "user.email", "t@example.com"], check=True, env=env)

            (repo / "a.txt").write_text("base\n", encoding="utf-8")
            subprocess.run(["git", "-C", str(repo), "add", "a.txt"], check=True, env=env)
            subprocess.run(["git", "-C", str(repo), "commit", "-qm", "base"], check=True, env=env)

            subprocess.run(["git", "-C", str(repo), "checkout", "-qb", "feat"], check=True, env=env)
            (repo / "b.txt").write_text("mid\n", encoding="utf-8")
            subprocess.run(["git", "-C", str(repo), "add", "b.txt"], check=True, env=env)
            subprocess.run(["git", "-C", str(repo), "commit", "-qm", "mid"], check=True, env=env)
            mid_sha = subprocess.check_output(
                ["git", "-C", str(repo), "rev-parse", "HEAD"], text=True, env=env
            ).strip()

            subprocess.run(["git", "-C", str(repo), "checkout", "-q", "main"], check=True, env=env)
            subprocess.run(["git", "-C", str(repo), "merge", "-q", "--no-ff", "feat", "-m", "merge feat"], check=True, env=env)
            merge_sha = subprocess.check_output(
                ["git", "-C", str(repo), "rev-parse", "HEAD"], text=True, env=env
            ).strip()

            # Sanity: intermediate commit IS an ancestor, so merge-base --is-ancestor alone is unsafe.
            is_anc = subprocess.run(
                ["git", "-C", str(repo), "merge-base", "--is-ancestor", mid_sha, "main"],
                check=False,
                env=env,
            )
            self.assertEqual(is_anc.returncode, 0)

            fp_lines = subprocess.check_output(
                ["git", "-C", str(repo), "rev-list", "--first-parent", "main"], text=True, env=env
            ).splitlines()
            self.assertIn(merge_sha, fp_lines)
            self.assertNotIn(mid_sha, fp_lines)

    def test_first_parent_check_avoids_pipefail_sigpipe(self) -> None:
        deploy_script = (SCRIPTS / "deploy-prod.sh").read_text(encoding="utf-8")
        self.assertNotIn("rev-list --first-parent origin/main | grep", deploy_script)
        self.assertIn('grep -Fxq "${TARGET_SHA}" <<< "${first_parent_list}"', deploy_script)

        env = _clean_git_env()
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            subprocess.run(["git", "init", "-q", "-b", "main", str(repo)], check=True, env=env)
            stream_lines = []
            for idx in range(1, 251):
                stream_lines.append("commit refs/heads/main")
                stream_lines.append(f"mark :{idx}")
                stream_lines.append(f"committer Test <t@example.com> {1700000000 + idx} +0000")
                msg = f"commit {idx}\n"
                stream_lines.append(f"data {len(msg)}")
                stream_lines.append(msg.rstrip("\n"))
                if idx > 1:
                    stream_lines.append(f"from :{idx - 1}")
                stream_lines.append("")
            subprocess.run(
                ["git", "-C", str(repo), "fast-import", "--quiet"],
                input="\n".join(stream_lines) + "\n",
                text=True,
                check=True,
                env=env,
            )
            tip_sha = subprocess.check_output(
                ["git", "-C", str(repo), "rev-parse", "main"], text=True, env=env
            ).strip()
            second_sha = subprocess.check_output(
                ["git", "-C", str(repo), "rev-parse", "main~1"], text=True, env=env
            ).strip()
            check_cmd = (
                'set -euo pipefail; '
                'first_parent_list="$(git -C "$1" rev-list --first-parent main)"; '
                'grep -Fxq "$2" <<< "${first_parent_list}"'
            )
            for sha in (tip_sha, second_sha):
                proc = subprocess.run(
                    ["bash", "-c", check_cmd, "bash", str(repo), sha],
                    capture_output=True,
                    text=True,
                    check=False,
                    env=env,
                )
                self.assertEqual(proc.returncode, 0, proc.stderr)
            missing = subprocess.run(
                ["bash", "-c", check_cmd, "bash", str(repo), "0" * 40],
                capture_output=True,
                text=True,
                check=False,
                env=env,
            )
            self.assertNotEqual(missing.returncode, 0)

    def test_helper_classify_diff(self) -> None:
        proc = self.run_helper(
            "classify-diff",
            stdin_text="Dockerfile\ncrates/qsuite-factor-service/src/store/migrate_v24.rs\nbins/qsuite/src/main.rs\n",
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        data = json.loads(proc.stdout)
        self.assertTrue(data["full_image"])
        self.assertTrue(data["has_migration"])
        self.assertTrue(data["notify_protocol_cli"])

        clean = json.loads(
            self.run_helper("classify-diff", stdin_text="README.md\nweb/src/App.tsx\n").stdout
        )
        self.assertFalse(clean["full_image"])
        self.assertFalse(clean["has_migration"])
        self.assertFalse(clean["notify_protocol_cli"])

    def test_helper_verify_ci(self) -> None:
        sha = "a" * 64
        ok_runs = [{"databaseId": 1, "event": "push", "status": "completed", "conclusion": "success", "headSha": sha}]
        self.assertEqual(self.run_helper("verify-ci", "--commit", sha, stdin_text=json.dumps(ok_runs)).returncode, 0)

        for bad_runs in [
            [],
            [{"databaseId": 2, "event": "pull_request", "status": "completed", "conclusion": "success", "headSha": sha}],
            [{"databaseId": 3, "event": "push", "status": "in_progress", "conclusion": None, "headSha": sha}],
            [{"databaseId": 4, "event": "push", "status": "completed", "conclusion": "failure", "headSha": sha}],
            [{"databaseId": 5, "event": "push", "status": "completed", "conclusion": "success", "headSha": "b" * 64}],
        ]:
            with self.subTest(bad_runs=bad_runs):
                res = self.run_helper("verify-ci", "--commit", sha, stdin_text=json.dumps(bad_runs))
                self.assertNotEqual(res.returncode, 0)

    def test_helper_resolve_health_timeout(self) -> None:
        self.assertEqual(
            self.run_helper("resolve-health-timeout", "--has-migration", "0").stdout.strip(),
            "120",
        )
        self.assertEqual(
            self.run_helper("resolve-health-timeout", "--has-migration", "1").stdout.strip(),
            "1800",
        )
        self.assertEqual(
            self.run_helper("resolve-health-timeout", "--has-migration", "1", "--override", "3600").stdout.strip(),
            "3600",
        )
        for bad in ("0", "-1", "abc", "12.5"):
            with self.subTest(bad=bad):
                self.assertNotEqual(
                    self.run_helper("resolve-health-timeout", "--has-migration", "0", "--override", bad).returncode,
                    0,
                )

    def test_helper_check_health_payload(self) -> None:
        ok = self.run_helper(
            "check-health-payload",
            "--expected-build-id",
            "abc123456789-linux-x86_64",
            stdin_text=json.dumps({"status": "ok", "build_id": "abc123456789-linux-x86_64", "protocol_version": 24}),
        )
        self.assertEqual(ok.returncode, 0, ok.stderr)

        mismatch = self.run_helper(
            "check-health-payload",
            "--expected-build-id",
            "abc123456789-linux-x86_64",
            stdin_text=json.dumps({"status": "ok", "build_id": "old000000000-linux-x86_64", "protocol_version": 23}),
        )
        self.assertEqual(mismatch.returncode, 2)

        bad_status = self.run_helper(
            "check-health-payload",
            "--expected-build-id",
            "abc123456789-linux-x86_64",
            stdin_text=json.dumps({"status": "degraded", "build_id": "abc123456789-linux-x86_64"}),
        )
        self.assertEqual(bad_status.returncode, 1)

        bad_json = self.run_helper(
            "check-health-payload",
            "--expected-build-id",
            "abc123456789-linux-x86_64",
            stdin_text="not-json",
        )
        self.assertEqual(bad_json.returncode, 1)

    def test_helper_select_rollback_and_ledger_entry(self) -> None:
        prev = "1" * 64
        curr = "2" * 64
        no_prev = json.dumps({
            "target_sha": curr,
            "short_sha": curr[:12],
            "build_id": f"{curr[:12]}-linux-x86_64",
            "prev_sha": None,
            "has_migration": False,
            "result": "succeeded",
        })
        self.assertNotEqual(self.run_helper("select-rollback", stdin_text=no_prev).returncode, 0)

        safe_entry = json.dumps({
            "target_sha": curr,
            "short_sha": curr[:12],
            "build_id": f"{curr[:12]}-linux-x86_64",
            "prev_sha": prev,
            "has_migration": False,
            "result": "succeeded",
        })
        failed_later = json.dumps({
            "target_sha": "3" * 64,
            "short_sha": "3" * 12,
            "build_id": "3" * 12 + "-linux-x86_64",
            "prev_sha": curr,
            "has_migration": True,
            "result": "failed",
        })
        rb_ok = self.run_helper("select-rollback", stdin_text=safe_entry + "\n" + failed_later + "\n")
        self.assertEqual(rb_ok.returncode, 0, rb_ok.stderr)
        payload = json.loads(rb_ok.stdout)
        self.assertEqual(payload["prev_sha"], prev)
        self.assertEqual(payload["prev_short"], prev[:12])
        self.assertEqual(payload["prev_build_id"], f"{prev[:12]}-linux-x86_64")

        mig_entry = json.dumps({
            "target_sha": curr,
            "short_sha": curr[:12],
            "build_id": f"{curr[:12]}-linux-x86_64",
            "prev_sha": prev,
            "has_migration": True,
            "pre_migration_backup": "/data/qsuite/backups/pre.db",
            "result": "succeeded",
        })
        blocked = self.run_helper("select-rollback", "--after-db-restore", "0", stdin_text=mig_entry)
        self.assertEqual(blocked.returncode, 3)
        self.assertIn("Roll-Forward", blocked.stderr)
        self.assertIn("/data/qsuite/backups/pre.db", blocked.stderr)

        allowed = self.run_helper("select-rollback", "--after-db-restore", "1", stdin_text=mig_entry)
        self.assertEqual(allowed.returncode, 0, allowed.stderr)

        # Locked rollback target mode: succeeds when ledger tail matches, refuses when D appended!
        locked_ok = self.run_helper(
            "select-rollback",
            "--after-db-restore", "1",
            "--locked-target-sha", prev,
            "--locked-build-id", f"{prev[:12]}-linux-x86_64",
            "--locked-from-sha", curr,
            stdin_text=mig_entry,
        )
        self.assertEqual(locked_ok.returncode, 0, locked_ok.stderr)
        locked_payload = json.loads(locked_ok.stdout)
        self.assertEqual(locked_payload["prev_sha"], prev)

        newer_d = json.dumps({
            "target_sha": "4" * 64,
            "short_sha": "4" * 12,
            "build_id": "4" * 12 + "-linux-x86_64",
            "prev_sha": curr,
            "has_migration": False,
            "result": "succeeded",
        })
        locked_refused = self.run_helper(
            "select-rollback",
            "--after-db-restore", "1",
            "--locked-target-sha", prev,
            "--locked-build-id", f"{prev[:12]}-linux-x86_64",
            "--locked-from-sha", curr,
            stdin_text=mig_entry + "\n" + newer_d + "\n",
        )
        self.assertEqual(locked_refused.returncode, 4)
        self.assertIn("拒绝重新选版", locked_refused.stderr)

        entry_proc = self.run_helper(
            "format-ledger-entry",
            "--action", "deploy",
            "--target-sha", curr,
            "--short-sha", curr[:12],
            "--build-id", f"{curr[:12]}-linux-x86_64",
            "--prev-sha", prev,
            "--full-image", "0",
            "--has-migration", "1",
            "--pre-migration-backup", "/data/qsuite/backups/pre.db",
            "--ci-verified", "1",
            "--protocol-version", "24",
            "--result", "succeeded",
        )
        self.assertEqual(entry_proc.returncode, 0, entry_proc.stderr)
        entry = json.loads(entry_proc.stdout)
        for key in (
            "deployed_at",
            "action",
            "target_sha",
            "short_sha",
            "build_id",
            "prev_sha",
            "full_image",
            "has_migration",
            "pre_migration_backup",
            "ci_verified",
            "protocol_version",
            "result",
        ):
            self.assertIn(key, entry)

    def test_health_wait_fails_fast_on_crash_or_build_mismatch(self) -> None:
        source = (SCRIPTS / "deploy-prod.sh").read_text(encoding="utf-8")
        fn_block = source.split("<<'REMOTE_HEALTH'\n", 1)[1].split("\nREMOTE_HEALTH", 1)[0]

        crash = self.run_bash(
            "set -euo pipefail\n"
            'docker() { if [[ $1 == inspect ]]; then echo "false 1 exited"; elif [[ $1 == logs ]]; then echo "boom log"; fi; }\n'
            'curl() { echo "should not be called" >&2; return 1; }\n'
            + fn_block
            + '\nwait_for_health_and_verify "abc-linux-x86_64" "sha256:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee" 1800\n'
        )
        self.assertNotEqual(crash.returncode, 0)
        self.assertIn("立即中止等待", crash.stderr)
        self.assertIn("boom log", crash.stderr)

        mismatch = self.run_bash(
            "set -euo pipefail\n"
            'docker() { if [[ $1 == inspect ]]; then echo "true 0 running"; elif [[ $1 == logs ]]; then echo "old log"; fi; }\n'
            'curl() { printf \'{"status":"ok","build_id":"wrong-linux-x86_64","protocol_version":24}\'; }\n'
            + fn_block
            + '\nwait_for_health_and_verify "expected-linux-x86_64" "sha256:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee" 1800\n'
        )
        self.assertNotEqual(mismatch.returncode, 0)
        self.assertIn("build_id mismatch", mismatch.stderr)

        healthy = self.run_bash(
            "set -euo pipefail\n"
            'docker() { if [[ $1 == inspect && $3 == "{{.Image}}" ]]; then echo "sha256:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"; '
            'elif [[ $1 == inspect && $3 == "{{.State.Running}}" ]]; then echo "true"; '
            'elif [[ $1 == inspect && $3 == "{{.RestartCount}}" ]]; then echo "0"; '
            'elif [[ $1 == inspect ]]; then echo "true 0 running"; fi; }\n'
            'curl() { printf \'{"status":"ok","build_id":"expected-linux-x86_64","protocol_version":24}\'; }\n'
            + fn_block
            + '\nwait_for_health_and_verify "expected-linux-x86_64" "sha256:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee" 5\n'
        )
        self.assertEqual(healthy.returncode, 0, healthy.stderr)
        self.assertIn("health verified: build_id=expected-linux-x86_64", healthy.stdout)

    def local_guard(
        self,
        env_code: int = 0,
        worktree_code: int = 0,
        partial: bool = False,
        overlap: bool = False,
    ) -> tuple[subprocess.CompletedProcess[str], list[Path]]:
        source = (SCRIPTS / "deploy-local.sh").read_text(encoding="utf-8")
        # Include the exact setup and guard section, ending before the build phase.
        self.assertIn("\nexec 8<&-", source)
        prefix = source.split("command -v python3", 1)[0]
        setup = source.split("command -v python3", 1)[1].split("\nexec 8<&-", 1)[0]
        with tempfile.TemporaryDirectory(prefix="deploy guards ") as temp:
            root = Path(temp)
            extra = root / "other\ncheckout"
            primary = root / "primary checkout"
            mocks = """
git() {
    case "$*" in
        "rev-parse --local-env-vars")
            printf '%s\\n' FAKE_LOCAL_GIT_VARIABLE
            return "$ENV_CODE" ;;
        *"rev-parse --path-format=absolute --git-common-dir")
            printf '%s\\n' "$FIXTURE_ROOT/common"
            return 0 ;;
        *"worktree list --porcelain -z")
            printf 'worktree %s\\0HEAD abc\\0branch refs/heads/main\\0\\0' "$PRIMARY"
            if [[ $PARTIAL == 0 ]]; then
                printf 'worktree %s\\0HEAD def\\0detached\\0\\0' "$EXTRA"
            fi
            return "$WORKTREE_CODE" ;;
        *) echo "unexpected Git command" >&2; return 99 ;;
    esac
}
"""
            self.assertNotIn("while :; do", setup)
            body = prefix + mocks + "\ncommand -v python3" + setup
            body += '\nexec 8<&-\nprintf "accepted:\\n"\n'
            body += "[[ -z ${FAKE_LOCAL_GIT_VARIABLE+x} ]]\n"
            result = self.run_bash(
                body,
                {
                    "FIXTURE_ROOT": str(root),
                    "PRIMARY": str(primary),
                    "EXTRA": str(extra),
                    "ENV_CODE": str(env_code),
                    "WORKTREE_CODE": str(worktree_code),
                    "PARTIAL": str(int(partial)),
                    "FAKE_LOCAL_GIT_VARIABLE": "should be unset",
                    "QSUITE_DEPLOY_BUILD_DIR": str(root / "build"),
                    "QSUITE_BIN_DIR": str(extra / "bin" if overlap else root / "install"),
                    "QSUITE_WEB_DIR": str(root / "web" / "dist"),
                    "TMPDIR": str(root) + "/",
                },
            )
            residual = list(root.glob("tmp.*"))
            return result, residual

    def test_local_env_query_failure_stops(self) -> None:
        result, residual = self.local_guard(env_code=128)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Cannot read Git environment variables", result.stderr)
        self.assertNotIn("accepted:", result.stdout)
        self.assertEqual(residual, [])

    def test_worktree_failure_discards_partial_list_and_cleans_temp_file(self) -> None:
        for partial in (False, True):
            with self.subTest(partial=partial):
                result, residual = self.local_guard(worktree_code=128, partial=partial)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("Cannot read Git worktree list", result.stderr)
                self.assertNotIn("accepted:", result.stdout)
                self.assertEqual(residual, [])

    def test_worktree_nul_records_preserve_spaces_and_newlines(self) -> None:
        result, residual = self.local_guard()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stderr, "")
        self.assertIn("accepted:", result.stdout)
        self.assertEqual(residual, [])
        result, residual = self.local_guard(overlap=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Install destination overlaps", result.stderr)
        self.assertEqual(residual, [])

    def test_append_remote_ledger_survives_ssh_remote_shell_parsing(self) -> None:
        source = (SCRIPTS / "deploy-prod.sh").read_text(encoding="utf-8")
        marker_start = "append_remote_ledger() {"
        marker_end = "\n}\n\nregistry_repair_and_push_script()"
        self.assertIn(marker_start, source)
        self.assertIn(marker_end, source)
        func_source = source[
            source.index(marker_start) : source.index(marker_end) + len("\n}")
        ]

        expected_proc = self.run_helper(
            "format-ledger-entry",
            "--action",
            "deploy",
            "--deployed-at",
            "2026-12-21T09:28:17Z",
            "--target-sha",
            "73f41280b13c40cf3b663ef4490fe60ac2bc601157a5beeec7abcc76603142bf",
            "--short-sha",
            "73f41280b13c",
            "--build-id",
            "73f41280b13c-linux-x86_64",
            "--prev-sha",
            "867d869f7d0d82581fd4e88b53a592b15e87827026b5cba33adfc3976062b816",
            "--full-image",
            "0",
            "--has-migration",
            "1",
            "--pre-migration-backup",
            "/data/qsuite/backups/pre release $1 'quoted'.db",
            "--ci-verified",
            "1",
            "--protocol-version",
            "25",
            "--result",
            "succeeded",
        )
        self.assertEqual(expected_proc.returncode, 0, expected_proc.stderr)
        expected_doc = json.loads(expected_proc.stdout)

        with tempfile.TemporaryDirectory() as tmp:
            compose_dir = Path(tmp) / "compose"
            compose_dir.mkdir()
            proof = {"migration_snapshot": {"target_sha": expected_doc["target_sha"],
                     "path": expected_doc["pre_migration_backup"], "attempt": "a" * 32, "sha256": "b" * 64}}
            (compose_dir / "release-history.jsonl").write_text(json.dumps(proof) + "\n")
            harness = (
                "set -euo pipefail\n"
                f"HELPER={str(HELPER)!r}\n"
                f"DEPLOY_COMPOSE_DIR={str(compose_dir)!r}\n"
                "DEPLOY_SSH_TARGET=fake-host\n"
                "SSH_OPTS=(-o BatchMode=yes)\n"
                "PROTOCOL_VERSION=25\n"
                "ssh() {\n"
                "  while [[ $# -gt 0 ]]; do\n"
                "    case \"$1\" in\n"
                "      -o) shift 2 ;;\n"
                "      fake-host) shift; break ;;\n"
                "      *) shift ;;\n"
                "    esac\n"
                "  done\n"
                "  local remote_cmd=\"$*\"\n"
                "  /bin/sh -c \"$remote_cmd\"\n"
                "}\n"
                + func_source
                + "\n"
                "append_remote_ledger deploy "
                "73f41280b13c40cf3b663ef4490fe60ac2bc601157a5beeec7abcc76603142bf "
                "73f41280b13c "
                "73f41280b13c-linux-x86_64 "
                "867d869f7d0d82581fd4e88b53a592b15e87827026b5cba33adfc3976062b816 "
                "0 1 \"/data/qsuite/backups/pre release \\$1 'quoted'.db\" 1 succeeded\n"
            )
            result = self.run_bash(harness)
            self.assertEqual(result.returncode, 0, result.stderr)

            ledger_path = compose_dir / "release-history.jsonl"
            self.assertTrue(ledger_path.is_file())
            lines = ledger_path.read_text(encoding="utf-8").splitlines()
            self.assertEqual(len(lines), 2)
            self.assertEqual(json.loads(lines[0]), proof)
            actual_doc = json.loads(lines[1])
            self.assertEqual(actual_doc["snapshot_attempt"], "a" * 32)
            self.assertEqual(actual_doc["target_sha"], expected_doc["target_sha"])
            self.assertEqual(actual_doc["short_sha"], expected_doc["short_sha"])
            self.assertEqual(actual_doc["build_id"], expected_doc["build_id"])
            self.assertEqual(actual_doc["prev_sha"], expected_doc["prev_sha"])
            self.assertEqual(
                actual_doc["pre_migration_backup"],
                expected_doc["pre_migration_backup"],
            )
            self.assertEqual(actual_doc["protocol_version"], 25)
            self.assertTrue(actual_doc["ci_verified"])
            self.assertTrue(actual_doc["has_migration"])
            self.assertEqual(actual_doc["result"], "succeeded")

    def test_install_local_cli_behavior(self) -> None:
        script = SCRIPTS / "deploy-prod.sh"
        help_proc = subprocess.run(
            ["/bin/bash", str(script), "--help"],
            text=True,
            capture_output=True,
            check=False,
            timeout=10,
        )
        self.assertEqual(help_proc.returncode, 0, help_proc.stderr)
        self.assertIn("--skip-local-cli", help_proc.stdout)

        source = script.read_text(encoding="utf-8")
        marker_start = "install_local_cli() {"
        marker_end = "\n}\n\n# =============================================================================\n# 模式 1: --status（只读）"
        self.assertIn(marker_start, source)
        self.assertIn(marker_end, source)
        func_source = source[
            source.index(marker_start) : source.index(marker_end) + len("\n}")
        ]

        # Static wiring assertions: only called after successful deploy ledger append, never in rollback.
        rollback_block = source.split("# 模式 2: --rollback", 1)[1].split(
            "# 模式 3: 标准构建 / 生产发布", 1
        )[0]
        self.assertNotIn("install_local_cli", rollback_block)
        succeeded_marker = (
            'append_remote_ledger "deploy" "${TARGET_SHA}" "${BUILD_SHA}" "${BUILD_ID}" '
            '"${LEDGER_PREV_SHA}" "${FULL_IMAGE}" "${HAS_MIGRATION}" "${BACKUP_PATH}" '
            '"${CI_VERIFIED}" "succeeded"'
        )
        self.assertIn(succeeded_marker, source)
        after_ledger = source.split(succeeded_marker, 1)[1]
        self.assertIn("\n  install_local_cli\n", after_ledger)
        call_lines = [
            line.strip()
            for line in source.splitlines()
            if line.strip() == "install_local_cli"
        ]
        self.assertEqual(call_lines, ["install_local_cli"])

        base_harness = (
            "set -euo pipefail\n"
            'log() { printf "%s\\n" "$*"; }\n'
            'fail() { printf "ERROR: %s\\n" "$*" >&2; exit 1; }\n'
            'REPO_ROOT="$FAKE_REPO_ROOT"\n'
            'BUILD_SHA="abc123456789"\n'
            + func_source
            + "\ninstall_local_cli\n"
        )

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            fake_repo = tmp_path / "repo"
            empty_bin = tmp_path / "empty-bin"
            empty_bin.mkdir()
            ok_bin = tmp_path / "ok-bin"
            ok_bin.mkdir()
            fail_bin = tmp_path / "fail-bin"
            fail_bin.mkdir()

            ok_cargo = ok_bin / "cargo"
            ok_cargo.write_text(
                '#!/bin/bash\nprintf "cargo_args:%s\\n" "$*"\n', encoding="utf-8"
            )
            ok_cargo.chmod(0o755)
            fake_qsuite = ok_bin / "qsuite"
            fake_qsuite.write_text("#!/bin/bash\nexit 0\n", encoding="utf-8")
            fake_qsuite.chmod(0o755)

            fail_cargo = fail_bin / "cargo"
            fail_cargo.write_text("#!/bin/bash\nexit 1\n", encoding="utf-8")
            fail_cargo.chmod(0o755)

            # 1. SKIP_LOCAL_CLI=1 skips cargo entirely.
            skipped = self.run_bash(
                base_harness,
                {
                    "SKIP_LOCAL_CLI": "1",
                    "FAKE_REPO_ROOT": str(fake_repo),
                    "PATH": str(fail_bin),
                },
            )
            self.assertEqual(skipped.returncode, 0, skipped.stderr)
            self.assertIn("--skip-local-cli", skipped.stdout)
            self.assertNotIn("cargo_args:", skipped.stdout)

            # 2. cargo succeeds with expected locked+force+path arguments.
            installed = self.run_bash(
                base_harness,
                {
                    "SKIP_LOCAL_CLI": "0",
                    "FAKE_REPO_ROOT": str(fake_repo),
                    "PATH": str(ok_bin),
                },
            )
            self.assertEqual(installed.returncode, 0, installed.stderr)
            self.assertIn(
                f"cargo_args:install --locked --force --path {fake_repo}/bins/qsuite",
                installed.stdout,
            )
            self.assertIn(f"本机 qsuite CLI 更新完成: {fake_qsuite}", installed.stdout)

            # 3. cargo fails after prod deploy already succeeded.
            failed = self.run_bash(
                base_harness,
                {
                    "SKIP_LOCAL_CLI": "0",
                    "FAKE_REPO_ROOT": str(fake_repo),
                    "PATH": str(fail_bin),
                },
            )
            self.assertNotEqual(failed.returncode, 0)
            self.assertIn("生产部署已成功", failed.stderr)
            self.assertIn(
                "cargo install --locked --force --path bins/qsuite", failed.stderr
            )

            # 4. cargo missing from PATH warns and succeeds.
            missing = self.run_bash(
                base_harness,
                {
                    "SKIP_LOCAL_CLI": "0",
                    "FAKE_REPO_ROOT": str(fake_repo),
                    "PATH": str(empty_bin),
                },
            )
            self.assertEqual(missing.returncode, 0, missing.stderr)
            self.assertIn("WARN: 未检测到本机 cargo", missing.stdout)

    def test_helper_resolve_backup_keep(self) -> None:
        self.assertEqual(
            self.run_helper("resolve-backup-keep", "--value", "").stdout.strip(),
            "1",
        )
        self.assertEqual(
            self.run_helper("resolve-backup-keep", "--value", "1").stdout.strip(),
            "1",
        )
        self.assertEqual(
            self.run_helper("resolve-backup-keep", "--value", "5").stdout.strip(),
            "5",
        )
        for bad in ("0", "-1", "abc", "2.5"):
            with self.subTest(bad=bad):
                proc = self.run_helper("resolve-backup-keep", "--value", bad)
                self.assertNotEqual(proc.returncode, 0)
                self.assertIn("DEPLOY_PRE_RELEASE_BACKUP_KEEP", proc.stderr)

    def test_deploy_prod_backup_keep_env_guard(self) -> None:
        script = SCRIPTS / "deploy-prod.sh"
        help_proc = subprocess.run(
            ["/bin/bash", str(script), "--help"],
            text=True,
            capture_output=True,
            check=False,
            timeout=10,
        )
        self.assertEqual(help_proc.returncode, 0, help_proc.stderr)
        self.assertIn("DEPLOY_PRE_RELEASE_BACKUP_KEEP", help_proc.stdout)
        self.assertIn("默认: 1", help_proc.stdout)

        # PRE_RELEASE_BACKUP_KEEP fallback env var is also validated and honored
        env_bad_alias = os.environ.copy()
        env_bad_alias.pop("DEPLOY_PRE_RELEASE_BACKUP_KEEP", None)
        env_bad_alias["PRE_RELEASE_BACKUP_KEEP"] = "0"
        alias_proc = subprocess.run(
            ["/bin/bash", str(script), "--status"],
            text=True,
            capture_output=True,
            env=env_bad_alias,
            check=False,
            timeout=10,
        )
        self.assertNotEqual(alias_proc.returncode, 0)
        self.assertIn("DEPLOY_PRE_RELEASE_BACKUP_KEEP 必须为正整数", alias_proc.stderr)

        for bad in ("0", "-2", "abc"):
            with self.subTest(bad=bad):
                env = os.environ.copy()
                env["DEPLOY_PRE_RELEASE_BACKUP_KEEP"] = bad
                proc = subprocess.run(
                    ["/bin/bash", str(script), "--status"],
                    text=True,
                    capture_output=True,
                    env=env,
                    check=False,
                    timeout=10,
                )
                self.assertNotEqual(proc.returncode, 0)
                self.assertIn("DEPLOY_PRE_RELEASE_BACKUP_KEEP 必须为正整数", proc.stderr)

    def test_helper_prune_pre_release_backups(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)

            # 1. Missing directory is a clean no-op.
            missing_dir = root / "does-not-exist"
            res = self.run_helper(
                "prune-pre-release-backups",
                "--backups-dir",
                str(missing_dir),
                "--keep",
                "2",
            )
            self.assertEqual(res.returncode, 0, res.stderr)
            self.assertEqual(
                json.loads(res.stdout),
                {
                    "backups_dir": str(missing_dir),
                    "keep": 2,
                    "kept": [],
                    "deleted": [],
                    "freed_bytes": 0,
                    "freed_human": "0 B",
                    "errors": [],
                },
            )

            # 2. Dry-run and real prune with non-matching entries ignored.
            backups = root / "backups"
            backups.mkdir()
            (backups / "daily").mkdir()
            daily_file = backups / "daily" / "2026-12-25.db"
            daily_file.write_bytes(b"daily")
            (backups / "weekly").mkdir()
            weekly_file = backups / "weekly" / "w1.db"
            weekly_file.write_bytes(b"weekly")
            other_file = backups / "other.db"
            other_file.write_bytes(b"other")
            dir_match = backups / "pre-release-dir.db"
            dir_match.mkdir()

            specs = [
                ("pre-release-1-to-2.db", 100, 1000),
                ("pre-release-2-to-3.db", 200, 2000),
                ("pre-release-3-to-4.db", 300, 3000),
                ("pre-release-4-to-5.db", 400, 4000),
            ]
            for name, mtime, size in specs:
                f = backups / name
                f.write_bytes(b"x" * size)
                os.utime(f, (mtime, mtime))

            link_match = backups / "pre-release-link.db"
            link_match.symlink_to(backups / "pre-release-4-to-5.db")

            dry = self.run_helper(
                "prune-pre-release-backups",
                "--backups-dir",
                str(backups),
                "--keep",
                "2",
                "--dry-run",
            )
            self.assertEqual(dry.returncode, 0, dry.stderr)
            dry_doc = json.loads(dry.stdout)
            self.assertEqual(
                dry_doc["kept"], ["pre-release-4-to-5.db", "pre-release-3-to-4.db"]
            )
            self.assertEqual(
                dry_doc["deleted"], ["pre-release-2-to-3.db", "pre-release-1-to-2.db"]
            )
            self.assertEqual(dry_doc["freed_bytes"], 3000)
            self.assertTrue((backups / "pre-release-1-to-2.db").exists())

            real = self.run_helper(
                "prune-pre-release-backups",
                "--backups-dir",
                str(backups),
                "--keep",
                "2",
            )
            self.assertEqual(real.returncode, 0, real.stderr)
            real_doc = json.loads(real.stdout)
            self.assertEqual(
                real_doc["deleted"], ["pre-release-2-to-3.db", "pre-release-1-to-2.db"]
            )
            self.assertEqual(real_doc["freed_bytes"], 3000)
            self.assertFalse((backups / "pre-release-1-to-2.db").exists())
            self.assertFalse((backups / "pre-release-2-to-3.db").exists())
            self.assertTrue((backups / "pre-release-3-to-4.db").exists())
            self.assertTrue((backups / "pre-release-4-to-5.db").exists())
            self.assertTrue(daily_file.exists())
            self.assertTrue(weekly_file.exists())
            self.assertTrue(other_file.exists())
            self.assertTrue(dir_match.is_dir())
            self.assertTrue(link_match.is_symlink())

            # 3. Protection override keeps oldest explicitly protected file.
            prot_dir = root / "prot"
            prot_dir.mkdir()
            for name, mtime in [
                ("pre-release-oldest.db", 10),
                ("pre-release-mid.db", 20),
                ("pre-release-newest.db", 30),
            ]:
                p = prot_dir / name
                p.write_bytes(b"data")
                os.utime(p, (mtime, mtime))

            prot = self.run_helper(
                "prune-pre-release-backups",
                "--backups-dir",
                str(prot_dir),
                "--keep",
                "2",
                "--protect",
                str(prot_dir / "pre-release-oldest.db"),
            )
            self.assertEqual(prot.returncode, 0, prot.stderr)
            prot_doc = json.loads(prot.stdout)
            self.assertEqual(
                prot_doc["kept"], ["pre-release-newest.db", "pre-release-oldest.db"]
            )
            self.assertEqual(prot_doc["deleted"], ["pre-release-mid.db"])
            self.assertTrue((prot_dir / "pre-release-oldest.db").exists())
            self.assertFalse((prot_dir / "pre-release-mid.db").exists())
            self.assertTrue((prot_dir / "pre-release-newest.db").exists())

            # 4. Deterministic tie-breaking on identical mtime_ns.
            tie_dir = root / "tie"
            tie_dir.mkdir()
            for name in (
                "pre-release-a.db",
                "pre-release-b.db",
                "pre-release-c.db",
            ):
                p = tie_dir / name
                p.write_bytes(b"t")
                os.utime(p, ns=(1_700_000_000_000_000_000, 1_700_000_000_000_000_000))

            tie = self.run_helper(
                "prune-pre-release-backups",
                "--backups-dir",
                str(tie_dir),
                "--keep",
                "2",
            )
            self.assertEqual(tie.returncode, 0, tie.stderr)
            tie_doc = json.loads(tie.stdout)
            self.assertEqual(tie_doc["kept"], ["pre-release-c.db", "pre-release-b.db"])
            self.assertEqual(tie_doc["deleted"], ["pre-release-a.db"])

            # 5. --config-b64 handles spaces, $1, and single quotes cleanly.
            weird_dir = root / "compose $1 'quoted' dir" / "backups"
            weird_dir.mkdir(parents=True)
            for name, mtime in [
                ("pre-release-w1.db", 10),
                ("pre-release-w2.db", 20),
                ("pre-release-w3.db", 30),
            ]:
                p = weird_dir / name
                p.write_bytes(b"w" * 1024)
                os.utime(p, (mtime, mtime))

            cfg_b64 = base64.b64encode(
                json.dumps(
                    {
                        "backups_dir": str(weird_dir),
                        "keep": 2,
                        "protect": [str(weird_dir / "pre-release-w1.db")],
                    }
                ).encode("utf-8")
            ).decode("ascii")
            b64_res = self.run_helper("prune-pre-release-backups", "--config-b64", cfg_b64)
            self.assertEqual(b64_res.returncode, 0, b64_res.stderr)
            b64_doc = json.loads(b64_res.stdout)
            self.assertEqual(
                b64_doc["kept"], ["pre-release-w3.db", "pre-release-w1.db"]
            )
            self.assertEqual(b64_doc["deleted"], ["pre-release-w2.db"])
            self.assertEqual(b64_doc["freed_human"], "1.0 KiB")

            # 6. Default keep=1 prunes down to latest 1 pre-release backup while keeping daily/weekly.
            keep1_dir = root / "keep1"
            keep1_dir.mkdir()
            (keep1_dir / "daily").mkdir()
            (keep1_dir / "daily" / "d.db").write_bytes(b"d")
            (keep1_dir / "weekly").mkdir()
            (keep1_dir / "weekly" / "w.db").write_bytes(b"w")
            for name, mtime in [
                ("pre-release-old.db", 10),
                ("pre-release-mid.db", 20),
                ("pre-release-latest.db", 30),
            ]:
                p = keep1_dir / name
                p.write_bytes(b"k" * 512)
                os.utime(p, (mtime, mtime))
            k1_res = self.run_helper(
                "prune-pre-release-backups",
                "--backups-dir",
                str(keep1_dir),
            )
            self.assertEqual(k1_res.returncode, 0, k1_res.stderr)
            k1_doc = json.loads(k1_res.stdout)
            self.assertEqual(k1_doc["keep"], 1)
            self.assertEqual(k1_doc["kept"], ["pre-release-latest.db"])
            self.assertEqual(k1_doc["deleted"], ["pre-release-mid.db", "pre-release-old.db"])
            self.assertTrue((keep1_dir / "daily" / "d.db").exists())
            self.assertTrue((keep1_dir / "weekly" / "w.db").exists())

    def test_prune_remote_pre_release_backups_behavior(self) -> None:
        script = SCRIPTS / "deploy-prod.sh"
        source = script.read_text(encoding="utf-8")
        marker_start = "prune_remote_pre_release_backups() {"
        marker_end = "\n}\n\ninstall_local_cli() {"
        self.assertIn(marker_start, source)
        self.assertIn(marker_end, source)
        func_source = source[
            source.index(marker_start) : source.index(marker_end) + len("\n}")
        ]

        # Static wiring assertions: called exactly once, after succeeded ledger append, never in rollback.
        rollback_block = source.split("# 模式 2: --rollback", 1)[1].split(
            "# 模式 3: 标准构建 / 生产发布", 1
        )[0]
        self.assertNotIn("prune_remote_pre_release_backups", rollback_block)
        succeeded_marker = (
            'append_remote_ledger "deploy" "${TARGET_SHA}" "${BUILD_SHA}" "${BUILD_ID}" '
            '"${LEDGER_PREV_SHA}" "${FULL_IMAGE}" "${HAS_MIGRATION}" "${BACKUP_PATH}" '
            '"${CI_VERIFIED}" "succeeded"'
        )
        self.assertIn(succeeded_marker, source)
        after_ledger = source.split(succeeded_marker, 1)[1]
        self.assertIn("\n  prune_remote_pre_release_backups\n", after_ledger)
        call_lines = [
            line.strip()
            for line in source.splitlines()
            if line.strip() == "prune_remote_pre_release_backups"
        ]
        self.assertEqual(call_lines, ["prune_remote_pre_release_backups"])

        with tempfile.TemporaryDirectory() as tmp:
            compose_dir = Path(tmp) / "compose $1 'quoted'"
            backups = compose_dir / "backups"
            backups.mkdir(parents=True)
            (backups / "daily").mkdir()
            daily_file = backups / "daily" / "d1.db"
            daily_file.write_bytes(b"daily")
            other_file = backups / "other.db"
            other_file.write_bytes(b"other")

            for name, mtime in [
                ("pre-release-1-to-2.db", 10),
                ("pre-release-2-to-3.db", 20),
                ("pre-release-3-to-4.db", 30),
                ("pre-release-4-to-5.db", 40),
            ]:
                p = backups / name
                p.write_bytes(b"z" * 2048)
                os.utime(p, (mtime, mtime))

            protected_backup = str(backups / "pre-release-1-to-2.db")
            harness = (
                "set -euo pipefail\n"
                f"HELPER={shlex.quote(str(HELPER))}\n"
                f"DEPLOY_COMPOSE_DIR={shlex.quote(str(compose_dir))}\n"
                "DEPLOY_PRE_RELEASE_BACKUP_KEEP=2\n"
                "PREV_HEALTHY_RELIABLE=1\n"
                "PREV_HEALTHY_REASON=ledger\n"
                f"BACKUP_PATH={shlex.quote(protected_backup)}\n"
                'INHERIT_BACKUP_PATH=""\n'
                "DEPLOY_SSH_TARGET=fake-host\n"
                "SSH_OPTS=(-o BatchMode=yes)\n"
                'log() { printf "%s\\n" "$*"; }\n'
                "ssh() {\n"
                "  while [[ $# -gt 0 ]]; do\n"
                '    case "$1" in\n'
                "      -o) shift 2 ;;\n"
                "      fake-host) shift; break ;;\n"
                "      *) shift ;;\n"
                "    esac\n"
                "  done\n"
                '  local remote_cmd="$*"\n'
                '  /bin/sh -c "$remote_cmd"\n'
                "}\n"
                + func_source
                + "\nprune_remote_pre_release_backups\n"
            )
            ok = self.run_bash(harness)
            self.assertEqual(ok.returncode, 0, ok.stderr)
            self.assertIn("已清理旧迁移前备份 2 个", ok.stdout)
            self.assertIn("保留最新 2 个", ok.stdout)
            self.assertIn("pre-release-3-to-4.db", ok.stdout)
            self.assertIn("pre-release-2-to-3.db", ok.stdout)
            self.assertTrue((backups / "pre-release-1-to-2.db").exists())
            self.assertTrue((backups / "pre-release-4-to-5.db").exists())
            self.assertFalse((backups / "pre-release-2-to-3.db").exists())
            self.assertFalse((backups / "pre-release-3-to-4.db").exists())
            self.assertTrue(daily_file.exists())
            self.assertTrue(other_file.exists())

            fail_harness = (
                "set -euo pipefail\n"
                f"HELPER={shlex.quote(str(HELPER))}\n"
                f"DEPLOY_COMPOSE_DIR={shlex.quote(str(compose_dir))}\n"
                "DEPLOY_PRE_RELEASE_BACKUP_KEEP=2\n"
                "PREV_HEALTHY_RELIABLE=1\n"
                "PREV_HEALTHY_REASON=ledger\n"
                'BACKUP_PATH=""\n'
                'INHERIT_BACKUP_PATH=""\n'
                "DEPLOY_SSH_TARGET=fake-host\n"
                "SSH_OPTS=(-o BatchMode=yes)\n"
                'log() { printf "%s\\n" "$*"; }\n'
                "ssh() { return 255; }\n"
                + func_source
                + "\nprune_remote_pre_release_backups\n"
            )
            warn = self.run_bash(fail_harness)
            self.assertEqual(warn.returncode, 0, warn.stderr)
            self.assertIn("WARN: 自动清理旧迁移前备份失败（生产部署已成功）", warn.stdout)

            # PREV_HEALTHY_RELIABLE=0 -> fail-closed skips pre-release-*.db prune completely!
            unrel_extra = backups / "pre-release-extra-keep.db"
            unrel_extra.write_bytes(b"keep-me")
            unrel_harness = (
                "set -euo pipefail\n"
                f"HELPER={shlex.quote(str(HELPER))}\n"
                f"DEPLOY_COMPOSE_DIR={shlex.quote(str(compose_dir))}\n"
                "DEPLOY_PRE_RELEASE_BACKUP_KEEP=1\n"
                "PREV_HEALTHY_RELIABLE=0\n"
                "PREV_HEALTHY_REASON=prev_source_mismatch_last_deployed_sha\n"
                f"BACKUP_PATH={shlex.quote(protected_backup)}\n"
                f"INHERIT_BACKUP_PATH={shlex.quote(protected_backup)}\n"
                "DEPLOY_SSH_TARGET=fake-host\n"
                "SSH_OPTS=(-o BatchMode=yes)\n"
                'log() { printf "%s\\n" "$*"; }\n'
                'ssh() { echo "SSH_MUST_NOT_RUN"; return 1; }\n'
                + func_source
                + "\nprune_remote_pre_release_backups\n"
            )
            unrel_res = self.run_bash(unrel_harness)
            self.assertEqual(unrel_res.returncode, 0, unrel_res.stderr)
            self.assertIn("Fail-Closed 跳过旧 pre-release-*.db 热备清理", unrel_res.stdout)
            self.assertNotIn("SSH_MUST_NOT_RUN", unrel_res.stdout)
            self.assertTrue((backups / "pre-release-1-to-2.db").exists())
            self.assertTrue((backups / "pre-release-4-to-5.db").exists())
            self.assertTrue(unrel_extra.exists())

    def test_helper_resolve_prev_healthy_short_survives_force_redeploy_and_tampered_short(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ledger = Path(tmp) / "release-history.jsonl"
            # Even when short_sha is tampered ("oops"), full target_sha MUST be used!
            entries = [
                {"action": "deploy", "short_sha": "oops", "target_sha": "a" * 64, "result": "succeeded"},
                {"action": "deploy", "short_sha": "bbbbbbbbbbbb", "target_sha": "b" * 64, "result": "failed"},
                {
                    "action": "deploy",
                    "short_sha": "tampered",
                    "target_sha": "c" * 64,
                    "prev_sha": "a" * 64,
                    "result": "succeeded",
                },
            ]
            ledger.write_text("\n".join(json.dumps(e) for e in entries) + "\n", encoding="utf-8")
            # Force redeploy on cccccccccccc while .last_deployed_sha is ALSO cccccccccccc:
            # MUST still protect aaaaaaaaaaaa (from full target_sha, ignoring "oops" & failed b).
            res = self.run_helper(
                "resolve-prev-healthy",
                "--ledger-file",
                str(ledger),
                "--last-sha",
                "cccccccccccc",
                "--current-short",
                "cccccccccccc",
                "--current-sha",
                "c" * 64,
            )
            self.assertEqual(res.returncode, 0, res.stderr)
            doc = json.loads(res.stdout)
            self.assertTrue(doc["reliable"])
            self.assertEqual(doc["prev_short"], "aaaaaaaaaaaa")
            self.assertEqual(doc["prev_sha"], "a" * 64)

            # Corrupt JSON or invalid target_sha MUST fail-closed (reliable=False)
            corrupt_ledger = Path(tmp) / "corrupt.jsonl"
            corrupt_ledger.write_text("{bad json\n", encoding="utf-8")
            res_corrupt = self.run_helper(
                "resolve-prev-healthy",
                "--ledger-file",
                str(corrupt_ledger),
                "--last-sha",
                "111111111111",
                "--current-short",
                "222222222222",
            )
            self.assertEqual(res_corrupt.returncode, 0)
            self.assertFalse(json.loads(res_corrupt.stdout)["reliable"])

            bad_tsha_ledger = Path(tmp) / "bad_tsha.jsonl"
            bad_tsha_ledger.write_text(
                json.dumps({"action": "deploy", "short_sha": "111111111111", "target_sha": "bad", "result": "succeeded"}) + "\n",
                encoding="utf-8",
            )
            res_bad = self.run_helper(
                "resolve-prev-healthy",
                "--ledger-file",
                str(bad_tsha_ledger),
                "--last-sha",
                "111111111111",
                "--current-short",
                "222222222222",
            )
            self.assertFalse(json.loads(res_bad.stdout)["reliable"])

            # Fallback to .last_deployed_sha when ledger is empty and last != current.
            empty_ledger = Path(tmp) / "empty.jsonl"
            empty_ledger.write_text("", encoding="utf-8")
            res2 = self.run_helper(
                "resolve-prev-healthy",
                "--ledger-file",
                str(empty_ledger),
                "--last-sha",
                "111111111111",
                "--current-short",
                "222222222222",
            )
            self.assertEqual(res2.returncode, 0, res2.stderr)
            doc2 = json.loads(res2.stdout)
            self.assertTrue(doc2["reliable"])
            self.assertEqual(doc2["prev_short"], "111111111111")

            # Empty ledger AND empty .last_deployed_sha -> fail-closed reliable=False
            res3 = self.run_helper(
                "resolve-prev-healthy",
                "--ledger-file",
                str(empty_ledger),
                "--last-sha",
                "",
                "--current-short",
                "222222222222",
            )
            self.assertFalse(json.loads(res3.stdout)["reliable"])

    def test_helper_select_host_images_to_prune_strict_protection(self) -> None:
        docker_lines = "\n".join(
            [
                "127.0.0.1:5000/qsuite\tlatest\tsha256:img_curr",
                "127.0.0.1:5000/qsuite\t3af67b33a489\tsha256:img_curr",
                "127.0.0.1:5000/qsuite\ta61eca55fc87\tsha256:img_prev",
                "127.0.0.1:5000/qsuite\t010000000001\tsha256:img_old1",
                "127.0.0.1:5000/qsuite\t010000000002\tsha256:img_running_extra",
                "127.0.0.1:5000/qsuite\tstable\tsha256:img_custom_stable",
                "127.0.0.1:5000/qsuite\tcanary\tsha256:img_custom_canary",
                "127.0.0.1:5000/qsuite\tv1.2.3\tsha256:img_custom_semver",
                "127.0.0.1:5000/qsuite\t<none>\tsha256:img_dangling",
                "127.0.0.1:5000/qsuite-worker\tlatest\tsha256:w_curr",
                "127.0.0.1:5000/qsuite-worker\t3af67b33a489\tsha256:w_curr",
                "127.0.0.1:5000/qsuite-worker\ta61eca55fc87\tsha256:w_prev",
                "127.0.0.1:5000/qsuite-worker\t010000000001\tsha256:w_old1",
                "qsuite-runtime-base\tlatest\tsha256:base_master",
                "qsuite-worker-base\tlatest\tsha256:base_worker",
                "registry\t2\tsha256:reg2",
                "ubuntu\t24.04\tsha256:other",
            ]
        )
        res = self.run_helper(
            "select-host-images-to-prune",
            "--current-sha",
            "3af67b33a489",
            "--prev-sha",
            "a61eca55fc87",
            "--protected-image-id",
            "sha256:img_running_extra",
            "--protected-image-id",
            "sha256:reg2",
            stdin_text=docker_lines,
        )
        self.assertEqual(res.returncode, 0, res.stderr)
        doc = json.loads(res.stdout)
        self.assertEqual(
            doc["prune_refs"],
            [
                "127.0.0.1:5000/qsuite:010000000001",
                "127.0.0.1:5000/qsuite-worker:010000000001",
            ],
        )
        for must_keep in (
            "127.0.0.1:5000/qsuite:latest",
            "127.0.0.1:5000/qsuite:3af67b33a489",
            "127.0.0.1:5000/qsuite:a61eca55fc87",
            "127.0.0.1:5000/qsuite:010000000002",
            "127.0.0.1:5000/qsuite:stable",
            "127.0.0.1:5000/qsuite:canary",
            "127.0.0.1:5000/qsuite:v1.2.3",
        ):
            self.assertIn(must_keep, doc["kept_refs"])
        self.assertEqual(doc["skipped_unmanaged"], 4)

        # Missing prev_sha -> fail-closed returns empty prune_refs!
        res_fail_closed = self.run_helper(
            "select-host-images-to-prune",
            "--current-sha",
            "3af67b33a489",
            "--prev-sha",
            "",
            stdin_text=docker_lines,
        )
        self.assertEqual(res_fail_closed.returncode, 0)
        doc_fc = json.loads(res_fail_closed.stdout)
        self.assertEqual(doc_fc["prune_refs"], [])
        self.assertEqual(doc_fc["skipped_reason"], "unverified_prev_healthy")

    def test_prev_source_conflict_alias_sha_protection_and_force_redeploy_select_rollback(self) -> None:
        sha_a = "a" * 64
        sha_b = "b" * 64
        sha_c = "c" * 64
        with tempfile.TemporaryDirectory() as tmp:
            ledger = Path(tmp) / "release-history.jsonl"
            health_file = Path(tmp) / "health.json"
            # Ledger latest succeeded is A, but .last_deployed_sha is B while deploying C -> CONFLICT!
            ledger.write_text(
                json.dumps(
                    {
                        "deployed_at": "2026-12-27T01:00:00Z",
                        "action": "deploy",
                        "target_sha": sha_a,
                        "short_sha": sha_a[:12],
                        "build_id": f"{sha_a[:12]}-linux-x86_64",
                        "prev_sha": None,
                        "has_migration": False,
                        "result": "succeeded",
                    }
                )
                + "\n",
                encoding="utf-8",
            )
            res_conflict_last = self.run_helper(
                "resolve-prev-healthy",
                "--ledger-file",
                str(ledger),
                "--last-sha",
                sha_b[:12],
                "--current-short",
                sha_c[:12],
                "--current-sha",
                sha_c,
            )
            doc_cl = json.loads(res_conflict_last.stdout)
            self.assertFalse(doc_cl["reliable"])
            self.assertEqual(doc_cl["reason"], "prev_source_mismatch_last_deployed_sha")

            # Ledger & .last_deployed_sha say A, but live /api/health says B -> CONFLICT!
            health_file.write_text(
                json.dumps({"status": "ok", "build_id": f"{sha_b[:12]}-linux-x86_64"}),
                encoding="utf-8",
            )
            res_conflict_health = self.run_helper(
                "resolve-prev-healthy",
                "--ledger-file",
                str(ledger),
                "--last-sha",
                sha_a[:12],
                "--health-file",
                str(health_file),
                "--current-short",
                sha_c[:12],
                "--current-sha",
                sha_c,
            )
            doc_ch = json.loads(res_conflict_health.stdout)
            self.assertFalse(doc_ch["reliable"])
            self.assertEqual(doc_ch["reason"], "prev_source_mismatch_live_health")

            # Control: all three sources agree on A -> reliable=True, prev_sha=A!
            health_file.write_text(
                json.dumps({"status": "ok", "build_id": f"{sha_a[:12]}-linux-x86_64"}),
                encoding="utf-8",
            )
            res_consistent = self.run_helper(
                "resolve-prev-healthy",
                "--ledger-file",
                str(ledger),
                "--last-sha",
                sha_a[:12],
                "--health-file",
                str(health_file),
                "--current-short",
                sha_c[:12],
                "--current-sha",
                sha_c,
            )
            doc_ok = json.loads(res_consistent.stdout)
            self.assertTrue(doc_ok["reliable"])
            self.assertEqual(doc_ok["prev_sha"], sha_a)

        # Protect 12/40/64-char equivalent SHA aliases AND shared Image IDs!
        alias_lines = "\n".join(
            [
                f"127.0.0.1:5000/qsuite\t{sha_c[:12]}\tsha256:img_c",
                f"127.0.0.1:5000/qsuite\t{sha_c[:40]}\tsha256:img_c_40",
                f"127.0.0.1:5000/qsuite\t{sha_c}\tsha256:img_c_64",
                f"127.0.0.1:5000/qsuite\t{sha_b[:12]}\tsha256:img_b",
                f"127.0.0.1:5000/qsuite\t{sha_b[:40]}\tsha256:img_b_40",
                f"127.0.0.1:5000/qsuite\t{sha_b}\tsha256:img_b_64",
                "127.0.0.1:5000/qsuite\t111111111111\tsha256:img_b",  # shares img_b ID!
                "127.0.0.1:5000/qsuite\t222222222222\tsha256:img_old_real",
            ]
        )
        res_alias = self.run_helper(
            "select-host-images-to-prune",
            "--current-sha",
            sha_c[:12],
            "--current-full-sha",
            sha_c,
            "--prev-sha",
            sha_b[:12],
            "--prev-full-sha",
            sha_b,
            stdin_text=alias_lines,
        )
        self.assertEqual(res_alias.returncode, 0, res_alias.stderr)
        doc_alias = json.loads(res_alias.stdout)
        self.assertEqual(doc_alias["prune_refs"], ["127.0.0.1:5000/qsuite:222222222222"])
        for must_keep in (
            f"127.0.0.1:5000/qsuite:{sha_c[:12]}",
            f"127.0.0.1:5000/qsuite:{sha_c[:40]}",
            f"127.0.0.1:5000/qsuite:{sha_c}",
            f"127.0.0.1:5000/qsuite:{sha_b[:12]}",
            f"127.0.0.1:5000/qsuite:{sha_b[:40]}",
            f"127.0.0.1:5000/qsuite:{sha_b}",
            "127.0.0.1:5000/qsuite:111111111111",
        ):
            self.assertIn(must_keep, doc_alias["kept_refs"])

        # select-rollback succeeds after same-SHA --force-redeploy [B, C(prev=B), C(prev=B)]!
        def _mk(tsha: str, psha: str | None) -> str:
            return json.dumps(
                {
                    "deployed_at": "2026-12-27T01:00:00Z",
                    "action": "deploy",
                    "target_sha": tsha,
                    "short_sha": tsha[:12],
                    "build_id": f"{tsha[:12]}-linux-x86_64",
                    "prev_sha": psha,
                    "has_migration": False,
                    "pre_migration_backup": None,
                    "result": "succeeded",
                }
            )

        redeploy_ledger = "\n".join([_mk(sha_b, sha_a), _mk(sha_c, sha_b), _mk(sha_c, sha_b)]) + "\n"
        rb_res = self.run_helper("select-rollback", stdin_text=redeploy_ledger)
        self.assertEqual(rb_res.returncode, 0, rb_res.stderr)
        rb_doc = json.loads(rb_res.stdout)
        self.assertEqual(rb_doc["current_sha"], sha_c)
        self.assertEqual(rb_doc["prev_sha"], sha_b)

        # Control: tampered intermediate same-SHA redeploy with mismatched prev_sha STILL exits 4!
        tampered_ledger = "\n".join([_mk(sha_b, sha_a), _mk(sha_c, sha_a), _mk(sha_c, sha_b)]) + "\n"
        rb_bad = self.run_helper("select-rollback", stdin_text=tampered_ledger)
        self.assertEqual(rb_bad.returncode, 4)

        # Unrecognized action (e.g. "deploz") on succeeded intermediate entry MUST NOT be skipped!
        deploz_entry = json.dumps(
            {
                "deployed_at": "2026-12-27T01:00:00Z",
                "action": "deploz",
                "target_sha": sha_c,
                "short_sha": sha_c[:12],
                "build_id": f"{sha_c[:12]}-linux-x86_64",
                "prev_sha": sha_b,
                "has_migration": True,
                "pre_migration_backup": "/data/qsuite/backups/pre-release-b-to-c.db",
                "result": "succeeded",
            }
        )
        deploz_ledger = "\n".join([_mk(sha_b, sha_a), deploz_entry, _mk(sha_c, sha_b)]) + "\n"
        rb_deploz = self.run_helper("select-rollback", stdin_text=deploz_ledger)
        self.assertEqual(rb_deploz.returncode, 4)
        self.assertIn("action", rb_deploz.stderr)

        # Same-SHA --force-redeploy: inherits migration + backup AND enforces strict 3-source full build_id!
        with tempfile.TemporaryDirectory() as tmp2:
            mig_ledger = Path(tmp2) / "release-history.jsonl"
            health_f = Path(tmp2) / "health.json"
            mig_bk = f"/data/qsuite/backups/pre-release-{sha_b[:12]}-to-{sha_c[:12]}.db"
            mig_c = json.dumps(
                {
                    "deployed_at": "2026-12-27T01:00:00Z",
                    "action": "deploy",
                    "target_sha": sha_c,
                    "short_sha": sha_c[:12],
                    "build_id": f"{sha_c[:12]}-linux-x86_64",
                    "prev_sha": sha_b,
                    "has_migration": True,
                    "pre_migration_backup": mig_bk,
                    "result": "succeeded",
                }
            )
            mig_ledger.write_text("\n".join([_mk(sha_b, sha_a), mig_c]) + "\n", encoding="utf-8")

            # Consistent 3-source on C -> reliable=True + inherits has_migration=True & backup path!
            health_f.write_text(
                json.dumps({"status": "ok", "build_id": f"{sha_c[:12]}-linux-x86_64"}),
                encoding="utf-8",
            )
            r_inh = self.run_helper(
                "resolve-prev-healthy",
                "--ledger-file",
                str(mig_ledger),
                "--last-sha",
                sha_c[:12],
                "--health-file",
                str(health_f),
                "--current-short",
                sha_c[:12],
                "--current-sha",
                sha_c,
            )
            d_inh = json.loads(r_inh.stdout)
            self.assertTrue(d_inh["reliable"])
            self.assertEqual(d_inh["prev_sha"], sha_b)
            self.assertTrue(d_inh["inherit_has_migration"])
            self.assertEqual(d_inh["inherit_backup_path"], mig_bk)

            # Same-SHA --force-redeploy with .last_deployed_sha == B (conflicts with ledger C) -> fail-closed!
            r_conf_redeploy = self.run_helper(
                "resolve-prev-healthy",
                "--ledger-file",
                str(mig_ledger),
                "--last-sha",
                sha_b[:12],
                "--health-file",
                str(health_f),
                "--current-short",
                sha_c[:12],
                "--current-sha",
                sha_c,
            )
            d_cr = json.loads(r_conf_redeploy.stdout)
            self.assertFalse(d_cr["reliable"])
            self.assertEqual(d_cr["reason"], "prev_source_mismatch_last_deployed_sha")
            # Migration metadata still preserved even when cleanup fails closed!
            self.assertTrue(d_cr["inherit_has_migration"])
            self.assertEqual(d_cr["inherit_backup_path"], mig_bk)

            # Long build_id with same 12-char prefix as C but WRONG 40-char tail -> fail-closed!
            wrong_tail_40 = sha_c[:12] + ("f" * 28)
            health_f.write_text(
                json.dumps({"status": "ok", "build_id": f"{wrong_tail_40}-linux-x86_64"}),
                encoding="utf-8",
            )
            r_wrong_tail = self.run_helper(
                "resolve-prev-healthy",
                "--ledger-file",
                str(mig_ledger),
                "--last-sha",
                sha_c[:12],
                "--health-file",
                str(health_f),
                "--current-short",
                sha_c[:12],
                "--current-sha",
                sha_c,
            )
            d_wt = json.loads(r_wrong_tail.stdout)
            self.assertFalse(d_wt["reliable"])
            self.assertEqual(d_wt["reason"], "prev_source_mismatch_live_health")

            # Wrong build_id suffix (same 12-char prefix) -> fail-closed!
            health_f.write_text(
                json.dumps({"status": "ok", "build_id": f"{sha_c[:12]}-darwin-arm64"}),
                encoding="utf-8",
            )
            r_wrong_suf = self.run_helper(
                "resolve-prev-healthy",
                "--ledger-file",
                str(mig_ledger),
                "--last-sha",
                sha_c[:12],
                "--health-file",
                str(health_f),
                "--current-short",
                sha_c[:12],
                "--current-sha",
                sha_c,
            )
            self.assertFalse(json.loads(r_wrong_suf.stdout)["reliable"])

    def test_prune_remote_host_docker_artifacts_handles_2000_tags_empty_refs_and_failures(self) -> None:
        source = (SCRIPTS / "deploy-prod.sh").read_text(encoding="utf-8")
        func_source = (
            "prune_remote_host_docker_artifacts() {"
            + source.split("prune_remote_host_docker_artifacts() {", 1)[1].split(
                "\ninstall_local_cli() {", 1
            )[0]
        )

        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            fake_bin = tmp_dir / "bin"
            fake_bin.mkdir()
            docker_log = tmp_dir / "docker.log"
            # Fake docker supporting 2000+ tags, all-container ps/inspect, and controllable failures
            fake_docker = fake_bin / "docker"
            fake_docker.write_text(
                "#!/usr/bin/env bash\n"
                "set -euo pipefail\n"
                'printf "%s\\n" "$*" >> "$FAKE_DOCKER_LOG"\n'
                'case "$1" in\n'
                "  ps)\n"
                '    [[ "${FAKE_PS_FAIL:-0}" -eq 1 ]] && exit 1\n'
                '    [[ "${FAKE_PS_EMPTY:-0}" -eq 1 ]] && exit 0\n'
                '    printf "cid1\\ncid2\\ncid3\\n"\n'
                "    ;;\n"
                "  inspect)\n"
                '    [[ "${FAKE_INSPECT_FAIL:-0}" -eq 1 ]] && exit 1\n'
                '    if [[ "${FAKE_INSPECT_SHORT:-0}" -eq 1 ]]; then\n'
                '      printf "sha256:run1\\nsha256:run2\\n"\n'
                "    else\n"
                '      printf "sha256:run1\\nsha256:run2\\nsha256:run_extra\\n"\n'
                "    fi\n"
                "    ;;\n"
                "  images)\n"
                '    cat "$FAKE_IMAGES_FILE"\n'
                "    ;;\n"
                "  rmi)\n"
                '    [[ "${FAKE_RMI_FAIL:-0}" -eq 1 ]] && { echo "in use" >&2; exit 1; }\n'
                "    exit 0\n"
                "    ;;\n"
                "  image)\n"
                '    [[ "${FAKE_IMG_PRUNE_FAIL:-0}" -eq 1 ]] && { echo "prune err" >&2; exit 1; }\n'
                "    exit 0\n"
                "    ;;\n"
                "  buildx)\n"
                '    [[ "${FAKE_BUILDX_FAIL:-0}" -eq 1 ]] && { echo "no buildx" >&2; exit 1; }\n'
                "    exit 0\n"
                "    ;;\n"
                "  builder)\n"
                '    [[ "${FAKE_BUILDER_FAIL:-0}" -eq 1 ]] && { echo "builder err" >&2; exit 1; }\n'
                "    exit 0\n"
                "    ;;\n"
                "esac\n",
                encoding="utf-8",
            )
            fake_docker.chmod(0o755)

            images_file = tmp_dir / "images.txt"
            many_lines = [
                "127.0.0.1:5000/qsuite\t3af67b33a489\tsha256:curr",
                "127.0.0.1:5000/qsuite\ta61eca55fc87\tsha256:prev",
                "127.0.0.1:5000/qsuite\tstable\tsha256:stable",
                "127.0.0.1:5000/qsuite\t000000000000\tsha256:run_extra",
            ] + [f"127.0.0.1:5000/qsuite\t{i:012x}\tsha256:old{i}" for i in range(1, 2001)]
            images_file.write_text("\n".join(many_lines) + "\n", encoding="utf-8")

            def run_prune(extra_env: dict[str, str], prev_reliable: int = 1) -> subprocess.CompletedProcess[str]:
                docker_log.write_text("", encoding="utf-8")
                work_tmp = tmp_dir / "work"
                work_tmp.mkdir(exist_ok=True)
                harness = (
                    "set -euo pipefail\n"
                    f"export PATH={shlex.quote(str(fake_bin))}:$PATH\n"
                    f"TMP_DIR={shlex.quote(str(work_tmp))}\n"
                    f"HELPER={shlex.quote(str(HELPER))}\n"
                    "DEPLOY_SSH_TARGET=fake-host\n"
                    "SSH_OPTS=(-o BatchMode=yes)\n"
                    "MASTER_REPO=qsuite\n"
                    "WORKER_REPO=qsuite-worker\n"
                    "BUILD_SHA=3af67b33a489\n"
                    "PREV_HEALTHY_SHORT=a61eca55fc87\n"
                    f"PREV_HEALTHY_RELIABLE={prev_reliable}\n"
                    "PREV_HEALTHY_REASON=ledger\n"
                    'log() { printf "%s\\n" "$*"; }\n'
                    "ssh() {\n"
                    "  while [[ $# -gt 0 ]]; do\n"
                    '    case "$1" in\n'
                    "      -o) shift 2 ;;\n"
                    "      fake-host) shift; break ;;\n"
                    "      *) shift ;;\n"
                    "    esac\n"
                    "  done\n"
                    '  if [[ "$1" == "bash" ]]; then\n'
                    '    "$@"\n'
                    "  else\n"
                    '    if [[ "${FAKE_SSH_NON_JSON:-0}" -eq 1 ]]; then\n'
                    '      printf "Welcome to Aliyun Linux!\\nnot json at all\\n"\n'
                    "      return 0\n"
                    "    fi\n"
                    '    if [[ "${FAKE_SSH_BANNER:-0}" -eq 1 ]]; then\n'
                    '      printf "Authorized users only!\\n"\n'
                    "    fi\n"
                    '    /bin/sh -c "$*"\n'
                    "  fi\n"
                    "}\n"
                    + func_source
                    + "\nprune_remote_host_docker_artifacts\n"
                )
                return self.run_bash(
                    harness,
                    {
                        "FAKE_DOCKER_LOG": str(docker_log),
                        "FAKE_IMAGES_FILE": str(images_file),
                        **extra_env,
                    },
                )

            # 1. 2000+ tags stream via stdin cleanly (no ARG_MAX exit 126!), custom & running protected.
            r_2000 = run_prune({})
            self.assertEqual(r_2000.returncode, 0, r_2000.stderr)
            self.assertIn("移除旧 SHA 镜像 2000 个", r_2000.stdout)
            self.assertIn("Build Cache 清理=buildx", r_2000.stdout)
            dlog = docker_log.read_text(encoding="utf-8")
            self.assertNotIn("stable", dlog)
            self.assertNotIn("000000000000", dlog)
            self.assertIn("buildx prune -f --filter until=24h --keep-storage 2GB", dlog)

            # 2. Zero old tags still prunes Build Cache + buildx fallback preserves --keep-storage 2GB!
            images_file.write_text(
                "127.0.0.1:5000/qsuite\t3af67b33a489\tsha256:curr\n"
                "127.0.0.1:5000/qsuite\ta61eca55fc87\tsha256:prev\n",
                encoding="utf-8",
            )
            r_empty = run_prune({"FAKE_BUILDX_FAIL": "1"})
            self.assertEqual(r_empty.returncode, 0, r_empty.stderr)
            self.assertIn("移除旧 SHA 镜像 0 个", r_empty.stdout)
            self.assertIn("Build Cache 清理=builder", r_empty.stdout)
            self.assertIn(
                "builder prune -f --filter until=24h --keep-storage 2GB",
                docker_log.read_text(encoding="utf-8"),
            )

            # 3. Both buildx & builder fail -> logs real WARN (NOT "清理完成"), returns 0.
            r_cache_fail = run_prune({"FAKE_BUILDX_FAIL": "1", "FAKE_BUILDER_FAIL": "1"})
            self.assertEqual(r_cache_fail.returncode, 0, r_cache_fail.stderr)
            self.assertIn("WARN: 宿主机 Docker 清理部分失败", r_cache_fail.stdout)
            self.assertNotIn("宿主机 Docker 安全清理完成", r_cache_fail.stdout)

            # 4. docker inspect fails -> fail-closed aborts with WARN and executes ZERO rmi!
            r_ins_fail = run_prune({"FAKE_INSPECT_FAIL": "1"})
            self.assertEqual(r_ins_fail.returncode, 0, r_ins_fail.stderr)
            self.assertIn("Fail-Closed 跳过宿主机旧镜像与缓存清理", r_ins_fail.stdout)
            self.assertNotIn("rmi ", docker_log.read_text(encoding="utf-8"))

            # 5. docker ps returns empty -> fail-closed skips host image rmi AND docker image prune!
            images_file.write_text("\n".join(many_lines[:6]) + "\n", encoding="utf-8")
            r_ps_empty = run_prune({"FAKE_PS_EMPTY": "1"})
            self.assertEqual(r_ps_empty.returncode, 0, r_ps_empty.stderr)
            self.assertIn("运行容器镜像列表不完整", r_ps_empty.stdout)
            dlog_empty = docker_log.read_text(encoding="utf-8")
            self.assertNotIn("rmi ", dlog_empty)
            self.assertNotIn("image prune", dlog_empty)

            # 6. docker inspect returns fewer lines than docker ps -> fail-closed skips rmi AND image prune!
            r_ins_short = run_prune({"FAKE_INSPECT_SHORT": "1"})
            self.assertEqual(r_ins_short.returncode, 0, r_ins_short.stderr)
            self.assertIn("运行容器镜像列表不完整", r_ins_short.stdout)
            dlog_short = docker_log.read_text(encoding="utf-8")
            self.assertNotIn("rmi ", dlog_short)
            self.assertNotIn("image prune", dlog_short)

            # 6b. PREV_HEALTHY_RELIABLE=0 -> fail-closed skips ALL host cleanup (rmi, image prune, buildx)!
            r_unrel = run_prune({}, prev_reliable=0)
            self.assertEqual(r_unrel.returncode, 0, r_unrel.stderr)
            self.assertIn("Fail-Closed 跳过全部宿主机", r_unrel.stdout)
            self.assertEqual(docker_log.read_text(encoding="utf-8"), "")

            # 7. SSH exits 0 with login banner around JSON -> parses markers cleanly & returns 0!
            r_banner = run_prune({"FAKE_SSH_BANNER": "1"})
            self.assertEqual(r_banner.returncode, 0, r_banner.stderr)
            self.assertIn("宿主机 Docker 安全清理完成", r_banner.stdout)

            # 8. SSH exits 0 with completely non-JSON stdout -> WARN only, exit 0 (NEVER exit 1 / halted)!
            r_non_json = run_prune({"FAKE_SSH_NON_JSON": "1"})
            self.assertEqual(r_non_json.returncode, 0, r_non_json.stderr)
            self.assertIn("WARN: 远端宿主机 Docker 清理返回非 JSON 输出", r_non_json.stdout)

    def test_helper_format_current_release_and_deploy_guards(self) -> None:
        res = self.run_helper(
            "format-current-release",
            "--stage",
            "halted",
            "--action",
            "deploy",
            "--release-id",
            "rel-80",
            "--target-sha",
            "3" * 64,
            "--from-sha",
            "a" * 64,
            "--has-migration",
            "1",
            "--summary",
            'backup failed [/data/qsuite/b(FAKE).db] (/data/qsuite/backups/pre(1).db?mode=ro:42) file:///data/qsuite/a.db "/root/.ssh/my dir/id" \'/var/log/a\' C:\\Users\\admin\\k.pem Authorization: Bearer tok_auth_1 authorization=Basic dXNlcjpwYXNz db_password="s3 cr3t" secret_key=s_key_1 token=abc123',
        )
        self.assertEqual(res.returncode, 0, res.stderr)
        doc = json.loads(res.stdout)
        self.assertEqual(doc["stage"], "halted")
        self.assertIsNotNone(doc["finished_at"])
        self.assertTrue(doc["has_migration"])
        for forbidden in (
            "/data/qsuite",
            "FAKE",
            "pre(1).db",
            "/root/.ssh",
            "/var/log",
            "mode=ro",
            "C:\\Users",
            "tok_auth_1",
            "dXNlcjpwYXNz",
            "s3 cr3t",
            "s_key_1",
            "abc123",
        ):
            self.assertNotIn(forbidden, doc["summary"])
        self.assertIn("[<path>]", doc["summary"])
        self.assertIn("(<path>)", doc["summary"])
        self.assertIn("[REDACTED]", doc["summary"])

        # Reject invalid target_build_id, sensitive identifier, and invalid/out-of-range RFC3339 timestamps
        for bad_args in (
            ["--stage", "preflight", "--target-build-id", "bad build_id token=123"],
            ["--stage", "preflight", "--release-id", "rel-authorization-1"],
            ["--stage", "preflight", "--started-at", "password=leaked"],
            ["--stage", "preflight", "--started-at", "2026-12-27T06:30:00+08:60"],
            ["--stage", "preflight", "--started-at", "2026-12-27T06:30:00-00:99"],
            ["--stage", "preflight", "--started-at", "2026-12-27T06:30:00+24:00"],
        ):
            with self.subTest(bad_args=bad_args):
                proc = self.run_helper("format-current-release", *bad_args)
                self.assertNotEqual(proc.returncode, 0)

        # CLI guards for new flags in deploy-prod.sh
        script = SCRIPTS / "deploy-prod.sh"
        for args, marker in [
            (["--status", "--defer-terminal-stage"], "--defer-terminal-stage 仅允许用于常规生产发布"),
            (["--rollback", "--defer-terminal-stage"], "--defer-terminal-stage 仅允许用于常规生产发布"),
            (["--build-only", "--defer-terminal-stage"], "--defer-terminal-stage 仅允许用于常规生产发布"),
            (["--release-id", "../escape"], "--release-id 格式非法"),
        ]:
            with self.subTest(args=args):
                proc = subprocess.run(
                    ["/bin/bash", str(script), *args],
                    text=True,
                    capture_output=True,
                    check=False,
                    timeout=10,
                )
                self.assertNotEqual(proc.returncode, 0)
                self.assertIn(marker, proc.stderr)

        # Static red-line assertions on deploy-prod.sh
        src = script.read_text(encoding="utf-8")
        self.assertNotIn("--delete-untagged", src)
        self.assertNotIn("docker rmi -f", src)
        rollback_block = src.split("# 模式 2: --rollback", 1)[1].split("# 模式 3:", 1)[0]
        self.assertNotIn("prune_remote_host_docker_artifacts", rollback_block)
        # No global docker image prune inside REMOTE_RESTART (must only run after verify_repo_tags!)
        restart_block = src.split("cat <<'REMOTE_RESTART'\n", 1)[1].split("\nREMOTE_RESTART\n", 1)[0]
        restart_code = "\n".join(
            ln for ln in restart_block.splitlines() if not ln.lstrip().startswith("#")
        )
        self.assertNotIn("docker image prune", restart_code)
        # --defer-terminal-stage MUST NOT set PROGRESS_TERMINAL=1 before install_local_cli
        post_deploy_block = src.split("\n  prune_remote_host_docker_artifacts\n", 1)[1].split(
            'if [[ "${NOTIFY_PROTOCOL_CLI}"', 1
        )[0]
        before_cli, after_cli = post_deploy_block.split("\n  install_local_cli\n", 1)
        self.assertNotIn("PROGRESS_TERMINAL=1", before_cli)
        self.assertIn("PROGRESS_TERMINAL=1", after_cli)

    def test_deploy_prod_secondary_rollback_rejects_unrecognized_action_and_inherits_migration(self) -> None:
        src = (SCRIPTS / "deploy-prod.sh").read_text(encoding="utf-8")
        # 1. Verify same-SHA migration inheritance & non-overwriting Step 6 backup guard
        self.assertIn('if [[ "${INHERIT_HAS_MIGRATION}" -eq 1 ]]; then', src)
        self.assertIn('BACKUP_PATH="${INHERIT_BACKUP_PATH}"', src)
        self.assertIn('if [[ "${NEED_PRE_MIGRATION_BACKUP}" -eq 1 ]]; then', src)

        # 2. Extract and run deploy-prod.sh secondary rollback validator directly on unrecognized action
        marker_start = '  parsed_rb="$(python3 - "${rb_json}" "${TMP_DIR}/release-history.jsonl" \\\n    "${AFTER_DB_RESTORE}" "${ROLLBACK_TARGET_SHA}" "${ROLLBACK_BUILD_ID_ARG}" "${ROLLBACK_FROM_SHA}" \\\n    "${ROLLBACK_VERIFIED_BACKUP}" <<\'PY\'\n'
        marker_end = '\nPY\n)"'
        self.assertIn(marker_start, src)
        py_src = src.split(marker_start, 1)[1].split(marker_end, 1)[0]

        sha_a, sha_b, sha_c = "a" * 64, "b" * 64, "c" * 64
        rb_json = json.dumps(
            {
                "current_sha": sha_c,
                "prev_sha": sha_b,
                "current_short": sha_c[:12],
                "prev_short": sha_b[:12],
                "current_build_id": f"{sha_c[:12]}-linux-x86_64",
                "prev_build_id": f"{sha_b[:12]}-linux-x86_64",
                "has_migration": False,
                "pre_migration_backup": None,
            }
        )
        with tempfile.TemporaryDirectory() as tmp:
            ledger = Path(tmp) / "release-history.jsonl"
            ledger.write_text(
                "\n".join(
                    [
                        json.dumps(
                            {
                                "action": "deploy",
                                "target_sha": sha_b,
                                "prev_sha": sha_a,
                                "has_migration": False,
                                "pre_migration_backup": None,
                                "result": "succeeded",
                            }
                        ),
                        json.dumps(
                            {
                                "action": "deploz",
                                "target_sha": sha_c,
                                "prev_sha": sha_b,
                                "has_migration": True,
                                "pre_migration_backup": "/data/qsuite/backups/pre-release-b-to-c.db",
                                "result": "succeeded",
                            }
                        ),
                        json.dumps(
                            {
                                "action": "deploy",
                                "target_sha": sha_c,
                                "prev_sha": sha_b,
                                "has_migration": False,
                                "pre_migration_backup": None,
                                "result": "succeeded",
                            }
                        ),
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            proc = subprocess.run(
                [sys.executable, "-", rb_json, str(ledger), "0", "", "", "", ""],
                input=py_src,
                text=True,
                capture_output=True,
                check=False,
                timeout=10,
            )
            self.assertEqual(proc.returncode, 2)
            self.assertIn("unrecognized action", proc.stderr)

    def test_deploy_prod_no_ifs_tab_shift_on_conflict_redeploy_and_empty_ledger_short_sha(self) -> None:
        src = (SCRIPTS / "deploy-prod.sh").read_text(encoding="utf-8")
        # Zero tab-collapsing `IFS=$'\t' read` anywhere in deploy-prod.sh!
        self.assertNotIn("IFS=$'\\t' read", src)

        block_start = '  prev_healthy_json="$(python3 "${HELPER}" resolve-prev-healthy'
        block_end = '\n  RELEASE_STARTED_AT='
        self.assertIn(block_start, src)
        self.assertIn(block_end, src)
        parse_block = src.split(block_start, 1)[1].split(block_end, 1)[0]
        parse_block = block_start + parse_block

        sha_a, sha_b, sha_c = "a" * 64, "b" * 64, "c" * 64
        mig_bk = f"/data/qsuite/backups/pre-release-{sha_b[:12]}-to-{sha_c[:12]}.db"

        def run_block(ledger_text: str, last_sha: str, health_obj: dict[str, object], live_sha: str) -> dict[str, str]:
            with tempfile.TemporaryDirectory() as tmp:
                tmp_dir = Path(tmp)
                (tmp_dir / "release-history.jsonl").write_text(ledger_text, encoding="utf-8")
                (tmp_dir / "last-deployed-sha.txt").write_text(last_sha, encoding="utf-8")
                (tmp_dir / "health.json").write_text(json.dumps(health_obj), encoding="utf-8")
                harness = (
                    "set -euo pipefail\n"
                    f"TMP_DIR={shlex.quote(str(tmp_dir))}\n"
                    f"HELPER={shlex.quote(str(HELPER))}\n"
                    f"BUILD_SHA={shlex.quote(sha_c[:12])}\n"
                    f"TARGET_SHA={shlex.quote(sha_c)}\n"
                    f"LIVE_SHA={shlex.quote(live_sha)}\n"
                    "HAS_MIGRATION=0\n"
                    'BACKUP_PATH=""\n'
                    'log() { :; }\n'
                    + parse_block
                    + "\n"
                    'python3 -c \'import json, os; print(json.dumps({k: os.environ[k] for k in '
                    '("PREV_HEALTHY_RELIABLE","PREV_HEALTHY_SHORT","PREV_HEALTHY_SHA","PREV_HEALTHY_REASON","LEDGER_PREV_SHA","HAS_MIGRATION","BACKUP_PATH","INHERIT_HAS_MIGRATION","INHERIT_BACKUP_PATH")}))\'\n'
                )
                # Export parsed variables before python3 prints them
                harness = harness.replace(
                    "python3 -c 'import json, os;",
                    "export PREV_HEALTHY_RELIABLE PREV_HEALTHY_SHORT PREV_HEALTHY_SHA PREV_HEALTHY_REASON LEDGER_PREV_SHA HAS_MIGRATION BACKUP_PATH INHERIT_HAS_MIGRATION INHERIT_BACKUP_PATH\npython3 -c 'import json, os;",
                )
                proc = self.run_bash(harness)
                self.assertEqual(proc.returncode, 0, proc.stderr)
                return json.loads(proc.stdout)

        def _entry(tsha: str, psha: str | None, has_mig: bool = False, bk: str | None = None) -> str:
            return json.dumps(
                {
                    "deployed_at": "2026-12-27T01:00:00Z",
                    "action": "deploy",
                    "target_sha": tsha,
                    "short_sha": tsha[:12],
                    "build_id": f"{tsha[:12]}-linux-x86_64",
                    "prev_sha": psha,
                    "has_migration": has_mig,
                    "pre_migration_backup": bk,
                    "result": "succeeded",
                }
            )

        # Case 1: B->C WITH migration, then same-SHA --force-redeploy C with 3-source conflict (.last_deployed_sha=B)!
        out_mig_conflict = run_block(
            "\n".join([_entry(sha_b, sha_a), _entry(sha_c, sha_b, True, mig_bk)]) + "\n",
            sha_b[:12],
            {"status": "ok", "build_id": f"{sha_c[:12]}-linux-x86_64"},
            sha_c,
        )
        self.assertEqual(out_mig_conflict["PREV_HEALTHY_RELIABLE"], "0")
        self.assertEqual(out_mig_conflict["PREV_HEALTHY_SHORT"], "")
        self.assertEqual(out_mig_conflict["PREV_HEALTHY_SHA"], "")
        self.assertEqual(out_mig_conflict["PREV_HEALTHY_REASON"], "prev_source_mismatch_last_deployed_sha")
        self.assertEqual(out_mig_conflict["LEDGER_PREV_SHA"], sha_b)
        self.assertEqual(out_mig_conflict["HAS_MIGRATION"], "1")
        self.assertEqual(out_mig_conflict["BACKUP_PATH"], mig_bk)
        self.assertEqual(out_mig_conflict["INHERIT_BACKUP_PATH"], mig_bk)

        # Case 2: B->C WITHOUT migration, same-SHA --force-redeploy C with 3-source conflict!
        out_nomig_conflict = run_block(
            "\n".join([_entry(sha_b, sha_a), _entry(sha_c, sha_b, False, None)]) + "\n",
            sha_b[:12],
            {"status": "ok", "build_id": f"{sha_c[:12]}-linux-x86_64"},
            sha_c,
        )
        self.assertEqual(out_nomig_conflict["PREV_HEALTHY_RELIABLE"], "0")
        self.assertEqual(out_nomig_conflict["LEDGER_PREV_SHA"], sha_b)
        self.assertEqual(out_nomig_conflict["HAS_MIGRATION"], "0")
        self.assertEqual(out_nomig_conflict["BACKUP_PATH"], "")

        # Case 3 (Control): Empty ledger + 12-char .last_deployed_sha & matching /api/health -> NO shift & cleanup works!
        out_empty_ledger = run_block(
            "",
            sha_b[:12],
            {"status": "ok", "build_id": f"{sha_b[:12]}-linux-x86_64"},
            "",
        )
        self.assertEqual(out_empty_ledger["PREV_HEALTHY_RELIABLE"], "1")
        self.assertEqual(out_empty_ledger["PREV_HEALTHY_SHORT"], sha_b[:12])
        self.assertEqual(out_empty_ledger["PREV_HEALTHY_SHA"], "")
        self.assertEqual(out_empty_ledger["PREV_HEALTHY_REASON"], "last_deployed_sha")
        self.assertEqual(out_empty_ledger["INHERIT_HAS_MIGRATION"], "0")
        # Feeding these exact outputs into select-host-images-to-prune cleans obsolete tags normally!
        prune_check = self.run_helper(
            "select-host-images-to-prune",
            "--current-sha",
            sha_c[:12],
            "--current-full-sha",
            sha_c,
            "--prev-sha",
            out_empty_ledger["PREV_HEALTHY_SHORT"],
            "--prev-full-sha",
            out_empty_ledger["PREV_HEALTHY_SHA"],
            stdin_text="\n".join(
                [
                    f"127.0.0.1:5000/qsuite\t{sha_c[:12]}\tsha256:img_c",
                    f"127.0.0.1:5000/qsuite\t{sha_b[:12]}\tsha256:img_b",
                    "127.0.0.1:5000/qsuite\t000000000001\tsha256:img_old",
                ]
            ),
        )
        self.assertEqual(prune_check.returncode, 0, prune_check.stderr)
        pdoc = json.loads(prune_check.stdout)
        self.assertIsNone(pdoc["skipped_reason"])
        self.assertEqual(pdoc["prune_refs"], ["127.0.0.1:5000/qsuite:000000000001"])

    def test_helper_format_current_release_redacts_unquoted_spaced_paths_preserving_prose(self) -> None:
        cases = [
            (
                "failed reading /data/my dir/FAKE.db；继续下一轮",
                "failed reading <path>；继续下一轮",
                ("FAKE.db", "my dir"),
            ),
            (
                "open file:///data/my dir/sub folder/FAKE.db 进度 6/12",
                "open <path> 进度 6/12",
                ("FAKE.db", "sub folder"),
            ),
            (
                r"load C:\Program Files\FAKE\db.sqlite 正在回滚",
                "load <path> 正在回滚",
                ("Program", "Files", "FAKE", "db.sqlite"),
            ),
            (
                "load D:/My Data/sub dir/FAKE(1).db: access denied",
                "load <path>: access denied",
                ("My Data", "FAKE"),
            ),
            (
                "read ~/my dir/my file.db (round 2/12)",
                "read <path> (round 2/12)",
                ("my dir", "my file.db"),
            ),
            (
                "backup /data/my dir/FAKE.db and ~/other dir/FAKE2.db, next step",
                "backup <path> and <path>, next step",
                ("FAKE.db", "FAKE2.db", "my dir", "other dir"),
            ),
        ]
        for raw_summary, expected, forbidden_tokens in cases:
            with self.subTest(raw_summary=raw_summary):
                res = self.run_helper(
                    "format-current-release",
                    "--stage",
                    "halted",
                    "--release-id",
                    "rel-sp-1",
                    "--summary",
                    raw_summary,
                )
                self.assertEqual(res.returncode, 0, res.stderr)
                out_summary = json.loads(res.stdout)["summary"]
                self.assertEqual(out_summary, expected)
                for tok in forbidden_tokens:
                    self.assertNotIn(tok, out_summary)

    def test_shared_path_redaction_vectors_across_helper(self) -> None:
        fixture_path = SCRIPTS / "testdata" / "path_redaction_cases.json"
        cases = json.loads(fixture_path.read_text(encoding="utf-8"))
        self.assertGreaterEqual(len(cases), 80)

        import importlib.util

        spec = importlib.util.spec_from_file_location(
            "deploy_prod_helper", SCRIPTS / "deploy_prod_helper.py"
        )
        assert spec is not None and spec.loader is not None
        helper_mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(helper_mod)

        for case in cases:
            with self.subTest(case_id=case["id"]):
                out = helper_mod._sanitize_summary(case["input"])
                self.assertEqual(out, case["expected"])
                for tok in case.get("forbidden", []):
                    self.assertNotIn(tok, out or "")

        # Spot-check CLI entrypoint `format-current-release` on critical multi-word / paren / CJK / >256-char cases
        spot_ids = {
            "posix_multiword_filename_line",
            "posix_space_inner_paren_ext_query_line",
            "posix_zh_dir_space_ext_line",
            "posix_deep_path_over_256_chars",
            "posix_deep_path_body_over_256_chars",
        }
        matched_spot_ids: set[str] = set()
        for case in cases:
            if case["id"] not in spot_ids:
                continue
            matched_spot_ids.add(case["id"])
            with self.subTest(cli_case=case["id"]):
                res = self.run_helper(
                    "format-current-release",
                    "--stage",
                    "halted",
                    "--release-id",
                    "rel-vec-cli",
                    "--summary",
                    case["input"],
                )
                self.assertEqual(res.returncode, 0, res.stderr)
                out = json.loads(res.stdout)["summary"]
                self.assertEqual(out, case["expected"])
                for tok in case.get("forbidden", []):
                    self.assertNotIn(tok, out)
        self.assertEqual(matched_spot_ids, spot_ids)

    def test_abnormal_prev_markers_preserve_ledger_rollback_chain_and_skip_backup_prune(self) -> None:
        """Full matrix: truncated/non-hex/missing .last_deployed_sha and corrupt/empty /api/health
        under same-SHA --force-redeploy (with & without migration) MUST keep reliable=0, preserve
        verifiable ledger_prev_sha & migration chain so select-rollback exits 0, and fail-closed
        skip pre-release-*.db backup pruning inside an isolated TemporaryDirectory."""
        src = (SCRIPTS / "deploy-prod.sh").read_text(encoding="utf-8")
        parse_start = '  prev_healthy_json="$(python3 "${HELPER}" resolve-prev-healthy \\\n'
        parse_end = '\n  RELEASE_STARTED_AT='
        self.assertIn(parse_start, src)
        parse_block = src.split(parse_start, 1)[1].split(parse_end, 1)[0]
        parse_block = parse_start + parse_block

        prune_fn_start = "prune_remote_pre_release_backups() {\n"
        prune_fn_end = "\nupdate_remote_release_progress() {"
        self.assertIn(prune_fn_start, src)
        prune_fn_src = prune_fn_start + src.split(prune_fn_start, 1)[1].split(prune_fn_end, 1)[0]

        host_prune_fn_start = "prune_remote_host_docker_artifacts() {\n"
        host_prune_fn_end = "\ninstall_local_cli() {"
        self.assertIn(host_prune_fn_start, src)
        host_prune_fn_src = (
            host_prune_fn_start
            + src.split(host_prune_fn_start, 1)[1].split(host_prune_fn_end, 1)[0]
        )

        sha_a = "a" * 64
        sha_b = "b" * 64
        sha_c = "c" * 64
        orig_backup = "/data/qsuite/backups/pre-release-b-to-c.db"

        abnormal_markers = [
            ("truncated_last_sha", sha_c[:4], json.dumps({"status": "ok", "build_id": f"{sha_c[:12]}-linux-x86_64"}), "invalid_last_deployed_sha"),
            ("non_hex_last_sha", "oops-not-hex!", json.dumps({"status": "ok", "build_id": f"{sha_c[:12]}-linux-x86_64"}), "invalid_last_deployed_sha"),
            ("missing_last_sha", "", json.dumps({"status": "ok", "build_id": f"{sha_c[:12]}-linux-x86_64"}), "missing_last_deployed_sha"),
            ("corrupt_health_json", sha_c[:12], "{broken-json", "invalid_health_payload"),
            ("unreachable_health_empty", sha_c[:12], "", "health_unreachable"),
        ]

        for has_migration in (False, True):
            backup_field = orig_backup if has_migration else None
            initial_ledger = "\n".join(
                [
                    json.dumps(
                        {
                            "deployed_at": "2026-12-27T01:00:00Z",
                            "action": "deploy",
                            "target_sha": sha_b,
                            "short_sha": sha_b[:12],
                            "build_id": f"{sha_b[:12]}-linux-x86_64",
                            "prev_sha": sha_a,
                            "has_migration": False,
                            "pre_migration_backup": None,
                            "result": "succeeded",
                        }
                    ),
                    json.dumps(
                        {
                            "deployed_at": "2026-12-27T02:00:00Z",
                            "action": "deploy",
                            "target_sha": sha_c,
                            "short_sha": sha_c[:12],
                            "build_id": f"{sha_c[:12]}-linux-x86_64",
                            "prev_sha": sha_b,
                            "has_migration": has_migration,
                            "pre_migration_backup": backup_field,
                            "result": "succeeded",
                        }
                    ),
                ]
            ) + "\n"

            for case_name, last_sha_val, health_raw, expected_reason in abnormal_markers:
                with self.subTest(has_migration=has_migration, case=case_name):
                    with tempfile.TemporaryDirectory() as tmp:
                        tmp_path = Path(tmp)
                        (tmp_path / "release-history.jsonl").write_text(initial_ledger, encoding="utf-8")
                        (tmp_path / "last-deployed-sha.txt").write_text(last_sha_val, encoding="utf-8")
                        (tmp_path / "health.json").write_text(health_raw, encoding="utf-8")
                        backups_dir = tmp_path / "backups"
                        backups_dir.mkdir()
                        bk_keep = backups_dir / "pre-release-b-to-c.db"
                        bk_old = backups_dir / "pre-release-a-to-b.db"
                        bk_keep.write_bytes(b"orig-mig-backup")
                        bk_old.write_bytes(b"older-backup")

                        ssh_calls_log = tmp_path / "ssh-calls.log"
                        docker_calls_log = tmp_path / "docker-calls.log"
                        harness = f"""set -euo pipefail
HELPER={json.dumps(str(SCRIPTS / "deploy_prod_helper.py"))}
TMP_DIR={json.dumps(str(tmp_path))}
DEPLOY_COMPOSE_DIR={json.dumps(str(tmp_path))}
DEPLOY_PRE_RELEASE_BACKUP_KEEP=1
DEPLOY_SSH_TARGET=fake-host
MASTER_REPO=qsuite
WORKER_REPO=qsuite-worker
SSH_OPTS=()
BUILD_SHA={json.dumps(sha_c[:12])}
TARGET_SHA={json.dumps(sha_c)}
LIVE_SHA={json.dumps(sha_c)}
HAS_MIGRATION=0
BACKUP_PATH=""
log() {{ printf 'LOG: %s\\n' "$*"; }}
ssh() {{ printf '%s\\n' "$*" >> {json.dumps(str(ssh_calls_log))}; return 0; }}
docker() {{ printf '%s\\n' "$*" >> {json.dumps(str(docker_calls_log))}; return 0; }}
{prune_fn_src}
{host_prune_fn_src}
{parse_block}
prune_remote_pre_release_backups
prune_remote_host_docker_artifacts
printf 'OUT_RELIABLE=%s\\n' "${{PREV_HEALTHY_RELIABLE}}"
printf 'OUT_PREV_SHORT=%s\\n' "${{PREV_HEALTHY_SHORT}}"
printf 'OUT_PREV_SHA=%s\\n' "${{PREV_HEALTHY_SHA}}"
printf 'OUT_REASON=%s\\n' "${{PREV_HEALTHY_REASON}}"
printf 'OUT_LEDGER_PREV=%s\\n' "${{LEDGER_PREV_SHA}}"
printf 'OUT_HAS_MIG=%s\\n' "${{HAS_MIGRATION}}"
printf 'OUT_BACKUP=%s\\n' "${{BACKUP_PATH}}"
"""
                        proc = subprocess.run(
                            ["/bin/bash", "-c", harness],
                            text=True,
                            capture_output=True,
                            check=False,
                            timeout=15,
                        )
                        self.assertEqual(proc.returncode, 0, proc.stderr)
                        self.assertIn("Fail-Closed 跳过旧 pre-release-*.db 热备清理", proc.stdout)
                        self.assertIn("Fail-Closed 跳过全部宿主机 Docker 镜像与缓存清理", proc.stdout)
                        # Intercept stubs MUST NEVER be called (0 backup-prune calls AND 0 host image-prune calls)
                        self.assertFalse(ssh_calls_log.exists())
                        self.assertFalse(docker_calls_log.exists())
                        self.assertTrue(bk_keep.exists())
                        self.assertTrue(bk_old.exists())

                        kv = {}
                        for ln in proc.stdout.splitlines():
                            if ln.startswith("OUT_") and "=" in ln:
                                k, v = ln.split("=", 1)
                                kv[k] = v
                        self.assertEqual(kv["OUT_RELIABLE"], "0")
                        self.assertEqual(kv["OUT_PREV_SHORT"], "")
                        self.assertEqual(kv["OUT_PREV_SHA"], "")
                        self.assertEqual(kv["OUT_REASON"], expected_reason)
                        self.assertEqual(kv["OUT_LEDGER_PREV"], sha_b)
                        self.assertEqual(kv["OUT_HAS_MIG"], "1" if has_migration else "0")
                        self.assertEqual(kv["OUT_BACKUP"], orig_backup if has_migration else "")

                        # Append the new force-redeploy ledger entry and verify select-rollback succeeds cleanly
                        entry_proc = self.run_helper(
                            "format-ledger-entry",
                            "--action",
                            "deploy",
                            "--target-sha",
                            sha_c,
                            "--short-sha",
                            sha_c[:12],
                            "--build-id",
                            f"{sha_c[:12]}-linux-x86_64",
                            "--prev-sha",
                            kv["OUT_LEDGER_PREV"],
                            "--full-image",
                            "0",
                            "--has-migration",
                            kv["OUT_HAS_MIG"],
                            "--pre-migration-backup",
                            kv["OUT_BACKUP"],
                            "--ci-verified",
                            "1",
                            "--protocol-version",
                            "24",
                            "--result",
                            "succeeded",
                        )
                        self.assertEqual(entry_proc.returncode, 0, entry_proc.stderr)
                        updated_ledger = initial_ledger + entry_proc.stdout.strip() + "\n"

                        if not has_migration:
                            rb = self.run_helper(
                                "select-rollback",
                                "--after-db-restore",
                                "0",
                                stdin_text=updated_ledger,
                            )
                            self.assertEqual(rb.returncode, 0, rb.stderr)
                            rb_doc = json.loads(rb.stdout)
                            self.assertEqual(rb_doc["prev_sha"], sha_b)
                            self.assertFalse(rb_doc["has_migration"])
                        else:
                            # Without --after-db-restore -> exits 3 (DB restore required)
                            rb_block = self.run_helper(
                                "select-rollback",
                                "--after-db-restore",
                                "0",
                                stdin_text=updated_ledger,
                            )
                            self.assertEqual(rb_block.returncode, 3, rb_block.stderr)
                            # With --after-db-restore 1 -> exits 0 with original pre-migration backup intact!
                            rb_ok = self.run_helper(
                                "select-rollback",
                                "--after-db-restore",
                                "1",
                                stdin_text=updated_ledger,
                            )
                            self.assertEqual(rb_ok.returncode, 0, rb_ok.stderr)
                            rb_doc = json.loads(rb_ok.stdout)
                            self.assertEqual(rb_doc["prev_sha"], sha_b)
                            self.assertTrue(rb_doc["has_migration"])
                            self.assertEqual(rb_doc["pre_migration_backup"], orig_backup)


if __name__ == "__main__":
    unittest.main()
