"""Exercise the real ShellCheck gate using temporary, non-executable inputs."""

import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

CHECK = Path(__file__).with_name("check-shell.py").resolve()


class ShellGuardsTest(unittest.TestCase):
    def check(self, body, *, review=False, name="sample.sh", fake=None):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "scripts").mkdir()
            (root / "scripts" / name).write_text("#!/bin/bash\n" + body + "\n")
            env = os.environ.copy()
            if fake is not None:
                env["PATH"] = tmp
                (root / "bash").symlink_to("/bin/bash")
                if fake:
                    tool = root / "shellcheck"
                    tool.write_text("#!/bin/sh\nexit 2\n")
                    tool.chmod(0o700)
            args = [sys.executable, str(CHECK)]
            if review:
                args.append("--review")
            result = subprocess.run(
                args,
                cwd=root,
                env=env,
                text=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                check=False,
                timeout=20,
            )
            self.assertFalse((root / "executed").exists())
            return result

    def test_syntax_error_warning_and_error_block(self):
        for body, marker in [
            ("if true; then", "syntax check failed"),
            ('echo "$missing_variable"', "SC2154"),
            ("echo $((1.5+2))", "SC2079"),
        ]:
            with self.subTest(marker=marker):
                result = self.check(body)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(marker, result.stdout)

    def test_advisories_do_not_block_or_execute_scripts(self):
        result = self.check('touch executed\necho $1\necho "\x60uname\x60"')
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn("SC2086", result.stdout)
        self.assertIn("SC2006", result.stdout)

    def test_optional_return_check_is_advisory(self):
        body = 'if [[ -n "$(false)" ]]; then exit 1; fi'
        self.assertNotIn("SC2312", self.check(body).stdout)
        result = self.check(body, review=True)
        self.assertIn("SC2312", result.stdout)
        self.assertEqual(result.returncode, 0, result.stdout)

    def test_remote_fragment_blocks_at_original_line(self):
        body = "cat <<'REMOTE_TEST'\necho \"$missing_variable\"\nREMOTE_TEST"
        result = self.check(body, name="deploy-prod.sh")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("deploy-prod.sh:3:", result.stdout)
        self.assertIn("SC2154", result.stdout)

    def test_githooks_directory_is_checked(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "scripts").mkdir()
            (root / ".githooks").mkdir()
            (root / ".githooks" / "pre-commit").write_text(
                '#!/usr/bin/env bash\necho "$missing_hook_var"\n'
            )
            result = subprocess.run(
                [sys.executable, str(CHECK)],
                cwd=root,
                text=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                check=False,
                timeout=20,
            )
            self.assertNotEqual(result.returncode, 0)
            self.assertIn(".githooks/pre-commit:2:", result.stdout)
            self.assertIn("SC2154", result.stdout)

    def test_tool_missing_or_failed_blocks(self):
        for fake, message in [
            (False, "ShellCheck is required"),
            (True, "ShellCheck failed"),
        ]:
            with self.subTest(fake=fake):
                result = self.check("true", fake=fake)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(message, result.stdout)


if __name__ == "__main__":
    unittest.main()
