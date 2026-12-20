import contextlib
import io
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import heartbeat as h
import trial


class Trial(unittest.TestCase):
    def test_revocation_and_restart_preserve_deadline(self):
        self.enterContext(contextlib.redirect_stdout(io.StringIO()))
        with tempfile.TemporaryDirectory() as directory:
            data = Path(directory)
            with patch.object(h, "DATA", data), patch.object(trial, "maintain"):
                with (
                    patch.object(trial.time, "time", return_value=100),
                    patch.object(trial, "cache", side_effect=lambda name: data / name),
                ):
                    trial.command(h, "start", 1)
                with self.assertRaises(ValueError):
                    trial.command(h, "start", 72)
                end = trial.settings(data)["end"]
                trial.command(h, "revoke")
                self.assertFalse(trial.enabled(data))
                self.assertEqual(trial.settings(data)["end"], end)

    def test_invalid_and_expired_fail_closed(self):
        with tempfile.TemporaryDirectory() as directory:
            data = Path(directory)
            for content in (
                "{",
                "{}",
                '{"begin": 0, "end": 999999999999}',
                '{"begin": 100, "end": 101}',
            ):
                (data / "tools-trial.json").write_text(content)
                with patch.object(trial.time, "time", return_value=102):
                    self.assertFalse(trial.enabled(data))

    def test_readback_roots(self):
        root = "/tmp/project"
        viz = str(
            Path.home()
            / ".codex/visualizations/2000/01/01/00000000-0000-4000-8000-000000000001"
        )
        self.assertTrue(trial.roots_match([viz], [root], root))
        self.assertFalse(trial.roots_match(["/tmp/extra"], [root], root))
        self.assertFalse(trial.roots_match([], [root, "/tmp/cache"], root))
