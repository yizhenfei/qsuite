"""Offline boundary tests for the minimal SRE production-read gateway and rules."""

import ast
import errno
import importlib
import io
import json
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest.mock import patch

LIB = Path(__file__).resolve().parents[2] / "permissions"
sys.path.insert(0, str(LIB))
THREADS = {
    role: f"00000000-0000-4000-8000-{index:012d}"
    for index, role in enumerate(
        ("rd", "rd2", "rd3", "rd4", "qa", "sre", "release", "alerts"), 1
    )
}
CONFIG = {
    "home": "/fixture/home",
    "project": "/fixture/project",
    "repo": "fixture/project",
    "gh": "/usr/bin/gh",
    "reconcile_env": "/fixture/env",
    "proxy": "",
    "user": "fixture",
    "uid": 1000,
    "threads": THREADS,
}
fixture = types.ModuleType("settings")
fixture.CONFIG = CONFIG
fixture.SCRIPT_ROOT = Path("/fixture/scripts")
fixture.PINS = {}
real_settings_src = (LIB / "settings.py").read_text().split("CONFIG = ")[0]
settings_helpers = {"__file__": str(LIB / "settings.py")}
exec(compile(real_settings_src, str(LIB / "settings.py"), "exec"), settings_helpers)
fixture.rd_roles = settings_helpers["rd_roles"]
fixture.validate_threads = settings_helpers["validate_threads"]
with patch.dict(sys.modules, settings=fixture):
    ops = importlib.import_module("ops")


class Boundaries(unittest.TestCase):
    def test_bindings_only_allow_sre(self):
        self.assertEqual(ops.role_for(THREADS["sre"]), "sre")
        for tid in (
            "",
            "garbage",
            THREADS["rd"],
            THREADS["rd2"],
            THREADS["rd3"],
            THREADS["rd4"],
            THREADS["qa"],
            THREADS["release"],
            THREADS["alerts"],
        ):
            with self.assertRaises((ValueError, ops.Denied)):
                ops.role_for(tid)

    def test_settings_validate_dynamic_rd(self):
        valid_4 = dict(THREADS)
        fixture.validate_threads(valid_4)
        self.assertEqual(fixture.rd_roles(valid_4), ("rd", "rd2", "rd3", "rd4"))
        non_contig = {k: v for k, v in THREADS.items() if k != "rd2"}
        with self.assertRaises(ValueError):
            fixture.validate_threads(non_contig)
        out_of_range = THREADS | {"rd9": "00000000-0000-4000-8000-000000000099"}
        with self.assertRaises(ValueError):
            fixture.validate_threads(out_of_range)

    def test_scope_and_rules_align(self):
        self.assertEqual(ops.PERM, {"sre": {"who", "inspect", "inspect-once"}})
        sre_rules = (LIB / "sre.rules").read_text()
        common_rules = (LIB / "common.rules").read_text()
        release_rules = (LIB / "release.rules").read_text()
        self.assertFalse((LIB / "rd.rules").exists())
        self.assertFalse((LIB / "qa.rules").exists())
        self.assertNotIn("qsuite-ops", common_rules)
        self.assertIn('"verify-backup"', common_rules)
        self.assertIn('"issues"', common_rules)
        for op in ("verify", "request-review", "run", "resume", "bug", "comment"):
            self.assertIn(f'"{op}"', release_rules)
        watch_tree = ast.parse(
            (LIB.parent / "heartbeat/approval_watch.py").read_text()
        )
        actions = None
        for node in watch_tree.body:
            if (
                isinstance(node, ast.Assign)
                and len(node.targets) == 1
                and isinstance(node.targets[0], ast.Name)
                and node.targets[0].id == "ACTIONS"
            ):
                actions = set(ast.literal_eval(node.value.args[0]))
                break
        self.assertEqual(actions, ops.PERM["sre"])
        for op in ops.PERM["sre"]:
            self.assertIn(f'"{op}"', sre_rules)

    def test_dispatch_pins_heartbeat_and_modes(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            home = root / "home"
            project = root / "project"
            state = home / ".local/state/qsuite-ops"
            project.mkdir(parents=True)
            job = home / ".local/state/heartbeat/jobs/sre.json"
            job.parent.mkdir(parents=True)
            job.write_text(
                json.dumps(
                    {
                        "thread": THREADS["sre"],
                        "project": str(project),
                        "enabled": True,
                        "pending": {"marker": "[heartbeat sre fixture]"},
                    }
                )
            )
            payload = {
                "status": "ok",
                "coverage": {"gaps": ["g1"]},
                "findings": [{"id": "f1"}],
            }
            fake_proc = types.SimpleNamespace(
                returncode=0, stdout=json.dumps(payload).encode()
            )
            with (
                patch.multiple(ops, HOME=home, ROOT=project, STATE=state),
                patch.dict(ops.os.environ, {"CODEX_THREAD_ID": THREADS["sre"]}),
                patch.object(ops.Path, "cwd", return_value=project),
                patch.object(ops, "pinned") as pin_mock,
                patch.object(ops, "run", return_value=fake_proc) as run_mock,
            ):
                buf = io.StringIO()
                with patch.object(sys, "stdout", buf):
                    self.assertEqual(ops.dispatch(["who"]), 0)
                pin_mock.assert_not_called()
                self.assertIn("sre", buf.getvalue())

                buf = io.StringIO()
                with patch.object(sys, "stdout", buf):
                    self.assertEqual(ops.dispatch(["inspect-once"]), 0)
                pin_mock.assert_called_with(
                    ["sre_inspect.py", "sre_host.py", "sre_probe.py"]
                )
                self.assertIn("--no-state", run_mock.call_args.args[0])
                summary = json.loads(buf.getvalue())
                self.assertEqual(summary["findings"], 1)
                self.assertEqual(summary["gaps"], ["g1"])

                buf = io.StringIO()
                with patch.object(sys, "stdout", buf):
                    self.assertEqual(ops.dispatch(["inspect"]), 0)
                cmd = run_mock.call_args.args[0]
                self.assertIn("--state-dir", cmd)
                self.assertIn(str(state / "sre"), cmd)
                self.assertEqual(json.loads(buf.getvalue()), payload)

                job.write_text(
                    json.dumps(
                        {
                            "thread": THREADS["sre"],
                            "project": str(project),
                            "enabled": False,
                            "pending": None,
                        }
                    )
                )
                with self.assertRaises(ops.Denied):
                    ops.dispatch(["inspect"])
                # inspect-once does not require active heartbeat
                self.assertEqual(ops.dispatch(["inspect-once"]), 0)

    def test_pin_drift_and_secure_read_symlink(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            (root / "scripts").mkdir()
            (root / "scripts/x.py").write_text("drift")
            with (
                patch.multiple(
                    ops, ROOT=root, SCRIPT_ROOT=root / "scripts", PIN={"x.py": "0" * 64}
                ),
                self.assertRaises(ops.Denied),
            ):
                ops.pinned(["x.py"])
            file = root / "file"
            file.write_text("fixture")
            link = root / "link"
            link.symlink_to(file)
            with self.assertRaises(ops.Denied):
                ops.secure_read(link)

    def test_ops_main_reports_sanitized_errno(self):
        for exc, expected in (
            (
                OSError(errno.EROFS, "Read-only file system /secret/path"),
                "OSError(EROFS) (check .rules and restart codex app-server)",
            ),
            (
                FileNotFoundError(errno.ENOENT, "No such file /secret/path"),
                "FileNotFoundError(ENOENT)",
            ),
        ):
            buf = io.StringIO()
            with (
                patch.object(ops, "dispatch", side_effect=exc),
                patch.object(sys, "stderr", buf),
                self.assertRaises(SystemExit) as ctx,
            ):
                ops.main(["who"])
            self.assertEqual(ctx.exception.code, 64)
            text = buf.getvalue()
            self.assertIn(expected, text)
            self.assertNotIn("/secret/path", text)


if __name__ == "__main__":
    unittest.main()
