"""Offline deployment guard regressions. No deployment command is executed."""

import os
import subprocess
import tempfile
import unittest
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent


class DeployGuardsTest(unittest.TestCase):
    def run_bash(self, source, env=None):
        # Use a file so BASH_SOURCE resolves exactly as it does in the real entry point.
        with tempfile.TemporaryDirectory() as tmp:
            script = Path(tmp) / "scripts" / "guard.sh"
            script.parent.mkdir()
            script.write_text(source)
            return subprocess.run(
                ["/bin/bash", str(script)],
                cwd=tmp,
                text=True,
                capture_output=True,
                env={"PATH": os.environ["PATH"], **(env or {})},
                check=False,
                timeout=10,
            )

    def production_guard(self, status, allow=0):
        source = (SCRIPTS / "deploy-prod.sh").read_text()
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

    def test_production_rejects_failed_status_even_with_partial_output(self):
        for output in ("", " M file\n"):
            for allow in (0, 1):
                with self.subTest(output=output, allow=allow):
                    result = self.production_guard((output, 128), allow)
                    self.assertNotEqual(result.returncode, 0)
                    self.assertNotIn("accepted:", result.stdout)

    def test_production_clean_and_dirty_permissions(self):
        self.assertEqual(self.production_guard(("", 0)).stdout, "accepted:\n")
        self.assertNotEqual(self.production_guard((" M file\n", 0)).returncode, 0)
        result = self.production_guard((" M file\n", 0), 1)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout, "accepted:-dirty\n")

    def local_guard(self, env_code=0, worktree_code=0, partial=False, overlap=False):
        source = (SCRIPTS / "deploy-local.sh").read_text()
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
                    "QSUITE_BIN_DIR": str(
                        extra / "bin" if overlap else root / "install"
                    ),
                    "QSUITE_WEB_DIR": str(root / "web" / "dist"),
                    "TMPDIR": str(root) + "/",
                },
            )
            residual = list(root.glob("tmp.*"))
            return result, residual

    def test_local_env_query_failure_stops(self):
        result, residual = self.local_guard(env_code=128)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Cannot read Git environment variables", result.stderr)
        self.assertNotIn("accepted:", result.stdout)
        self.assertEqual(residual, [])

    def test_worktree_failure_discards_partial_list_and_cleans_temp_file(self):
        for partial in (False, True):
            with self.subTest(partial=partial):
                result, residual = self.local_guard(worktree_code=128, partial=partial)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("Cannot read Git worktree list", result.stderr)
                self.assertNotIn("accepted:", result.stdout)
                self.assertEqual(residual, [])

    def test_worktree_nul_records_preserve_spaces_and_newlines(self):
        result, residual = self.local_guard()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stderr, "")
        self.assertIn("accepted:", result.stdout)
        self.assertEqual(residual, [])
        result, residual = self.local_guard(overlap=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Install destination overlaps", result.stderr)
        self.assertEqual(residual, [])


if __name__ == "__main__":
    unittest.main()
