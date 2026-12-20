import contextlib
import fcntl
import hashlib
import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

try:
    from . import sre_inspect as cli
except ImportError:
    import sre_inspect as cli


def fixture():
    return {
        "active": [],
        "failed": [],
        "completed": [],
        "metrics": [],
        "alerts": {"active": [], "resolved": []},
        "autoscaler": [],
        "cloud_ops": [],
        "coverage": {"gaps": []},
    }


class TestCli(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.db = self.root / "offline.db"
        self.state = self.root / "state"

    def main(self, *args):
        output = io.StringIO()
        with (
            patch.object(sys, "argv", ["sre_inspect.py", *map(str, args)]),
            contextlib.redirect_stdout(output),
        ):
            code = cli.main()
        return code, json.loads(output.getvalue())

    def test_offline_no_state_never_uses_ssh_or_creates_state(self):
        with (
            patch.object(cli, "collect_db", return_value=fixture()) as collect,
            patch.object(cli.subprocess, "run", side_effect=AssertionError("unexpected subprocess")),
        ):
            code, report = self.main("--db", self.db, "--state-dir", self.state, "--no-state")
        self.assertEqual(code, 0)
        self.assertEqual(report["status"], "ok")
        collect.assert_called_once()
        self.assertEqual(collect.call_args.args[0], self.db)
        self.assertFalse(self.state.exists())
        self.assertEqual(list(self.root.iterdir()), [])

    def test_missing_database_returns_safe_json_error(self):
        with patch.object(cli.subprocess, "run", side_effect=AssertionError("unexpected subprocess")):
            code, report = self.main("--db", self.root / "missing-private-location.db", "--no-state")
        self.assertEqual(code, 1)
        self.assertEqual(report["status"], "error")
        self.assertNotIn("missing-private-location", json.dumps(report))
        self.assertFalse((self.root / "missing-private-location.db").exists())

    def test_concurrent_state_lock_is_busy_without_collection(self):
        self.state.mkdir()
        prefix = hashlib.sha256(str(self.db.resolve()).encode()).hexdigest()[:20]
        with (self.state / (prefix + ".lock")).open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            with patch.object(cli, "collect_db", side_effect=AssertionError("must not collect")):
                code, report = self.main("--db", self.db, "--state-dir", self.state)
        self.assertEqual(code, 3)
        self.assertEqual(report["status"], "busy")
        self.assertEqual(report["findings"], [])

    def test_corrupted_state_resets_and_saves_valid_history(self):
        self.state.mkdir()
        prefix = hashlib.sha256(str(self.db.resolve()).encode()).hexdigest()[:20]
        path = self.state / (prefix + ".json")
        path.write_text("not-json-private-marker")
        with patch.object(cli, "collect_db", return_value=fixture()):
            code, report = self.main("--db", self.db, "--state-dir", self.state)
        self.assertEqual(code, 0)
        self.assertIn("observation_history_reset", report["coverage"]["gaps"])
        history = json.loads(path.read_text())
        self.assertEqual(history["version"], 1)
        self.assertIsInstance(history["time"], int)
        self.assertNotIn("private-marker", json.dumps(report))

    def configure_client(self, url="http://expected.invalid:7878", mode=0o600):
        path = self.root / ".config/qsuite/client.toml"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(
            'default_profile="production"\n[profiles.production]\nurl='
            + json.dumps(url)
            + '\ntoken="private-test-token"\n'
        )
        path.chmod(mode)
        return path

    def token(self):
        response = subprocess.CompletedProcess([], 0, "hostname expected.invalid\n", "")
        with (
            patch.dict(os.environ, {}, clear=True),
            patch.object(cli.Path, "home", return_value=self.root),
            patch.object(cli.subprocess, "run", return_value=response) as run,
        ):
            token = cli.client_token()
        return token, run

    def test_client_file_requires_private_permissions_and_exact_destination(self):
        path = self.configure_client()
        token, run = self.token()
        self.assertEqual(token, "private-test-token")
        self.assertIn("-G", run.call_args.args[0])
        path.chmod(0o644)
        token, run = self.token()
        self.assertEqual(token, "")
        run.assert_not_called()
        for url in (
            "http://unexpected.invalid:7878",
            "http://expected.invalid:80",
            "http://expected.invalid",
            "http://expected.invalid:7878/private",
            "http://expected.invalid:7878/?credential=secret",
            "http://username:password@expected.invalid:7878",
        ):
            with self.subTest(url=url):
                self.configure_client(url)
                self.assertEqual(self.token()[0], "")

    def test_symlink_client_file_rejected(self):
        path = self.configure_client()
        target = self.root / "private.toml"
        path.rename(target)
        path.symlink_to(target)
        token, run = self.token()
        self.assertEqual(token, "")
        run.assert_not_called()

    def test_ssh_keeps_token_out_of_arguments_and_environment(self):
        token = "secret-token-marker"
        response = subprocess.CompletedProcess([], 0, '{"safe":true}', "")
        with (
            patch.dict(os.environ, {"QSUITE_SRE_READ_TOKEN": token}),
            patch.object(cli, "client_token", return_value=token),
            patch.object(cli.subprocess, "run", return_value=response) as run,
        ):
            result = cli.production()
        self.assertEqual(result, {"safe": True})
        args, kwargs = run.call_args
        self.assertNotIn(token, json.dumps(args))
        self.assertNotIn(token, json.dumps(kwargs.get("env", {})))
        self.assertNotIn("QSUITE_SRE_READ_TOKEN", kwargs.get("env", {}))
        self.assertIn(token, kwargs["input"])
        self.assertTrue(kwargs["timeout"] > 0)

    def test_timeout_error_does_not_echo_command_or_stderr(self):
        failure = subprocess.TimeoutExpired(
            ["ssh", "private-command-marker"],
            1,
            output="private-output-marker",
            stderr="private-stderr-marker",
        )
        with patch.object(cli, "production", side_effect=failure):
            code, report = self.main("--production", "--no-state")
        self.assertEqual(code, 1)
        self.assertEqual(report["status"], "error")
        self.assertNotIn("private-", json.dumps(report))
        self.assertFalse(self.state.exists())


if __name__ == "__main__":
    unittest.main()
