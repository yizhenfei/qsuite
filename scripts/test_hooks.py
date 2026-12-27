"""Offline regression tests for .githooks/pre-commit and .githooks/pre-push."""

from __future__ import annotations

import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
HOOKS_SRC = ROOT / ".githooks"


def _clean_git_env() -> dict[str, str]:
    return {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}


class GitHooksTest(unittest.TestCase):
    def _init_repo(self, tmp: Path) -> Path:
        repo = tmp / "repo"
        repo.mkdir()
        env = _clean_git_env()
        subprocess.run(["git", "init", "-q", str(repo)], check=True, env=env)
        subprocess.run(["git", "-C", str(repo), "config", "user.name", "Test"], check=True, env=env)
        subprocess.run(["git", "-C", str(repo), "config", "user.email", "test@example.com"], check=True, env=env)
        hooks_dir = repo / ".githooks"
        shutil.copytree(HOOKS_SRC, hooks_dir)
        for hook in ("pre-commit", "pre-push"):
            (hooks_dir / hook).chmod(0o755)
        return repo

    def _run_hook(
        self,
        repo: Path,
        hook: str,
        *,
        stdin_text: str = "",
        extra_env: dict[str, str] | None = None,
    ) -> subprocess.CompletedProcess[str]:
        env = _clean_git_env()
        env.pop("QSUITE_ALLOW_DIRECT_MAIN_PUSH", None)
        if extra_env:
            env.update(extra_env)
        return subprocess.run(
            [str(repo / ".githooks" / hook)],
            cwd=repo,
            input=stdin_text,
            text=True,
            capture_output=True,
            env=env,
            check=False,
            timeout=20,
        )

    def _install_stub_qa(self, repo: Path, exit_code: int = 0) -> Path:
        scripts = repo / "scripts"
        scripts.mkdir(exist_ok=True)
        log = repo / "qa-calls.log"
        qa = scripts / "qa-check.sh"
        qa.write_text(
            f"#!/usr/bin/env bash\nprintf '%s\\n' \"$*\" >> '{log}'\nexit {exit_code}\n",
            encoding="utf-8",
        )
        qa.chmod(0o755)
        return log

    def test_pre_commit_blocks_forbidden_artifacts(self) -> None:
        cases = [
            ("__pycache__/mod.pyc", "forbidden Python cache artifact"),
            ("examples/foo/target/artifact", "forbidden build target artifact"),
            ("data/local.db", "forbidden SQLite database file"),
        ]
        for rel, marker in cases:
            with self.subTest(rel=rel), tempfile.TemporaryDirectory() as tmp:
                repo = self._init_repo(Path(tmp))
                target = repo / rel
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_text("dummy\n", encoding="utf-8")
                subprocess.run(["git", "-C", str(repo), "add", "-f", rel], check=True, env=_clean_git_env())
                result = self._run_hook(repo, "pre-commit")
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(marker, result.stderr)

    def test_pre_commit_blocks_oversized_file(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = self._init_repo(Path(tmp))
            big = repo / "big.bin"
            big.write_bytes(b"\0" * (5 * 1024 * 1024 + 1))
            subprocess.run(["git", "-C", str(repo), "add", "big.bin"], check=True, env=_clean_git_env())
            result = self._run_hook(repo, "pre-commit")
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("exceeds 5 MiB limit", result.stderr)

    def test_pre_commit_blocks_private_key_header(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = self._init_repo(Path(tmp))
            key_header = "-----" + "BEGIN RSA " + "PRIVATE KEY" + "-----"
            key_file = repo / "secret.pem"
            key_file.write_text(key_header + "\nnot-a-real-key\n", encoding="utf-8")
            subprocess.run(["git", "-C", str(repo), "add", "secret.pem"], check=True, env=_clean_git_env())
            result = self._run_hook(repo, "pre-commit")
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("possible private key", result.stderr)

    def test_pre_commit_allows_clean_normal_file(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = self._init_repo(Path(tmp))
            note = repo / "README.txt"
            note.write_text("hello world\n", encoding="utf-8")
            subprocess.run(["git", "-C", str(repo), "add", "README.txt"], check=True, env=_clean_git_env())
            result = self._run_hook(repo, "pre-commit")
            self.assertEqual(result.returncode, 0, result.stderr)

    def test_pre_push_blocks_main_unless_overridden(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = self._init_repo(Path(tmp))
            log = self._install_stub_qa(repo, exit_code=0)
            line = "refs/heads/main 111111 refs/heads/main 000000\n"

            blocked = self._run_hook(repo, "pre-push", stdin_text=line)
            self.assertNotEqual(blocked.returncode, 0)
            self.assertIn("direct push to refs/heads/main is blocked", blocked.stderr)
            self.assertFalse(log.exists())

            allowed = self._run_hook(
                repo,
                "pre-push",
                stdin_text=line,
                extra_env={"QSUITE_ALLOW_DIRECT_MAIN_PUSH": "1"},
            )
            self.assertEqual(allowed.returncode, 0, allowed.stderr)
            self.assertEqual(log.read_text(encoding="utf-8").strip(), "static")

    def test_pre_push_blocks_dev_unless_overridden(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = self._init_repo(Path(tmp))
            log = self._install_stub_qa(repo, exit_code=0)
            line = "refs/heads/dev 111111 refs/heads/dev 000000\n"

            blocked = self._run_hook(repo, "pre-push", stdin_text=line)
            self.assertNotEqual(blocked.returncode, 0)
            self.assertIn("direct push to refs/heads/dev is blocked", blocked.stderr)
            self.assertFalse(log.exists())

            allowed = self._run_hook(
                repo,
                "pre-push",
                stdin_text=line,
                extra_env={"QSUITE_ALLOW_DIRECT_MAIN_PUSH": "1"},
            )
            self.assertEqual(allowed.returncode, 0, allowed.stderr)
            self.assertEqual(log.read_text(encoding="utf-8").strip(), "static")

    def test_pre_push_runs_static_gate_for_feature_branch(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = self._init_repo(Path(tmp))
            log = self._install_stub_qa(repo, exit_code=0)
            line = "refs/heads/feat/test 111111 refs/heads/feat/test 000000\n"

            ok = self._run_hook(repo, "pre-push", stdin_text=line)
            self.assertEqual(ok.returncode, 0, ok.stderr)
            self.assertEqual(log.read_text(encoding="utf-8").strip(), "static")

            self._install_stub_qa(repo, exit_code=1)
            fail = self._run_hook(repo, "pre-push", stdin_text=line)
            self.assertNotEqual(fail.returncode, 0)

    def test_pre_push_scrubs_git_local_env_vars(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = self._init_repo(Path(tmp))
            scripts = repo / "scripts"
            scripts.mkdir(exist_ok=True)
            log = repo / "env.log"
            qa = scripts / "qa-check.sh"
            qa.write_text(
                "#!/usr/bin/env bash\n"
                f"printf 'GIT_DIR=%s\\nGIT_WORK_TREE=%s\\n' \"${{GIT_DIR:-}}\" \"${{GIT_WORK_TREE:-}}\" > '{log}'\n",
                encoding="utf-8",
            )
            qa.chmod(0o755)
            line = "refs/heads/feat/test 111111 refs/heads/feat/test 000000\n"
            res = self._run_hook(
                repo,
                "pre-push",
                stdin_text=line,
                extra_env={
                    "GIT_DIR": "/nonexistent/leaked.git",
                    "GIT_WORK_TREE": "/nonexistent/work",
                },
            )
            self.assertEqual(res.returncode, 0, res.stderr)
            self.assertEqual(
                log.read_text(encoding="utf-8"),
                "GIT_DIR=\nGIT_WORK_TREE=\n",
            )


if __name__ == "__main__":
    unittest.main()
