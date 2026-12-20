import contextlib
import io
import json
import tempfile
import unittest
import uuid
from pathlib import Path
from unittest.mock import patch

import heartbeat as h


class Check(unittest.TestCase):
    def setUp(self):
        box = tempfile.TemporaryDirectory()
        self.addCleanup(box.cleanup)
        self.root = Path(box.name).resolve()
        self.home = self.root / "home"
        self.home.mkdir(exist_ok=True)
        for key, path in [
            ("HOME", self.home),
            ("DATA", self.root),
            ("JOBS", self.root / "jobs"),
            ("LOGS", self.root / "events"),
        ]:
            path.mkdir(exist_ok=True)
            self.enterContext(patch.object(h, key, path))
        self.enterContext(contextlib.redirect_stdout(io.StringIO()))
        real_load = h.load_prompt
        self.enterContext(
            patch.object(
                h,
                "load_prompt",
                side_effect=lambda path: (
                    "qsuite-fixture mapping"
                    if path.parent.name == "env"
                    else real_load(path)
                ),
            )
        )
        self.codex = self.enterContext(patch.object(h, "codex"))
        self.codex.return_value.returncode = 0
        self.id = str(uuid.uuid4())
        self.job = {
            "name": "smoke",
            "thread": self.id,
            "project": box.name,
            "enabled": True,
            "next": 200,
            "seconds": 60,
            "prompt": "ping",
            "pending": None,
            "sent": 0,
            "limit": 0,
            "completed": 0,
            "failures": 0,
        }
        self.phase = "idle"
        self.turns = [{"id": "old", "items": [], "status": "completed"}]

    def snapshot(self, job):
        return self.phase, self.turns

    def go(self, t=200):
        h.dispatch(self.job, self, t)

    def reply(self, status="completed"):
        marker = self.job["pending"]["marker"]
        self.turns = [
            {
                "id": "answer",
                "items": [
                    {
                        "type": "userMessage",
                        "content": [{"type": "text", "text": marker + "\nping"}],
                    }
                ],
                "status": status,
            }
        ]

    def test_start_new(self):
        from subprocess import CompletedProcess

        socket = json.dumps({"status": "running", "socketPath": "/tmp/test.sock"})
        self.codex.side_effect = [
            CompletedProcess([], 1, "", "no socket"),
            CompletedProcess([], 0, "", ""),
            CompletedProcess([], 0, socket, ""),
        ]
        with patch.dict(h.os.environ, {"HEARTBEAT_TIMER": "0"}):
            self.assertEqual(h.ensure_server(), "/tmp/test.sock")
        self.assertEqual(
            self.codex.call_args_list[1].args, ("app-server", "daemon", "start")
        )

    def test_timer_start(self):
        with (
            patch.dict(h.os.environ, {"HEARTBEAT_TIMER": "1"}),
            patch.object(
                h,
                "daemon_info",
                side_effect=[
                    {"status": "unreachable"},
                    {"status": "running", "socketPath": "/tmp/test.sock"},
                ],
            ),
            patch.object(h.subprocess, "run") as cmd,
        ):
            cmd.return_value.returncode = 0
            self.assertEqual(h.ensure_server(), "/tmp/test.sock")
            self.assertIn("devbox-codex.service", cmd.call_args.args[0])

    def test_reconfigure(self):
        self.job["enabled"] = False
        f = self.root / "prompt"
        f.write_text("changed")
        h.configure(self.job, "10m", f)
        j = h.get_job("smoke")
        self.assertEqual(j["seconds"], 600)
        self.assertEqual(j["prompt"], "changed")
        self.assertFalse(j["enabled"])
        self.assertEqual(j["thread"], self.id)

    def test_no_live_reconfiguration(self):
        with self.assertRaises(ValueError):
            h.configure(self.job, "5m")
        self.go()
        self.job["enabled"] = False
        with self.assertRaises(ValueError):
            h.configure(self.job, "1h")

    def test_reject_intervals(self):
        for value in ("0s", "-2m", "5", "12s"):
            with self.assertRaises(ValueError):
                h.interval(value)

    def role(self, name="qa"):
        self.job.update(name=name, thread=h.QSUITE_ROLES[name], project=h.PROJECT)
        if h.is_dev_role(name):
            return {
                "thread": {
                    "id": self.job["thread"],
                    "cwd": self.job["project"],
                    "status": {"type": "idle"},
                },
                "sandbox": {"type": "dangerFullAccess"},
                "approvalPolicy": "never",
                "approvalsReviewer": "auto_review",
            }
        return {
            "thread": {
                "id": self.job["thread"],
                "cwd": self.job["project"],
                "status": {"type": "idle"},
            },
            "sandbox": {
                "type": "workspaceWrite",
                "networkAccess": name == "sre",
                "writableRoots": [h.PROJECT],
            },
            "approvalPolicy": "on-request",
            "approvalsReviewer": "auto_review",
        }

    def test_template_is_unchanged_by_transport(self):
        self.role()
        for role in ("rd", "rd2", "qa", "sre", "release"):
            self.job.update(name=role, thread=h.QSUITE_ROLES[role])
            self.assertTrue(
                h.envelope(self.job).startswith("ping\n\n【DevBox 工具映射】")
            )
            self.assertEqual(self.job["prompt"], "ping")
            self.assertIn("qsuite-", h.envelope(self.job))

    def test_dev_sre_and_release_role_policies(self):
        for role in ("rd", "rd2", "qa"):
            with self.subTest(role=role):
                result = self.role(role)
                with patch.object(self, "call", create=True, return_value=result) as call:
                    h.apply_sandbox(self, self.job)
                kw = call.call_args_list[0].kwargs
                self.assertEqual(kw["approvalPolicy"], "never")
                self.assertEqual(kw["sandboxPolicy"], {"type": "dangerFullAccess"})
                self.assertTrue((h.role_cache(role) / "target").is_dir())
        for role in ("rd3", "rd8"):
            self.assertTrue(h.is_dev_role(role))
        for role, expected_net in (("sre", True), ("release", False)):
            with self.subTest(role=role):
                self.assertFalse(h.is_dev_role(role))
                result = self.role(role)
                with patch.object(self, "call", create=True, return_value=result) as call:
                    h.apply_sandbox(self, self.job)
                kw = call.call_args_list[0].kwargs
                self.assertEqual(kw["approvalPolicy"], "on-request")
                self.assertEqual(
                    kw["sandboxPolicy"],
                    {
                        "type": "workspaceWrite",
                        "networkAccess": expected_net,
                        "writableRoots": [self.job["project"]],
                    },
                )

    def test_readback_roots(self):
        root = str(self.root / "project")
        cache = str((self.home / ".cache").resolve())
        viz = str(
            self.home
            / ".codex/visualizations/2000/01/01/00000000-0000-4000-8000-000000000001"
        )
        self.assertTrue(h.roots_match([cache, viz], [root, cache], root))
        self.assertFalse(h.roots_match([cache, "/tmp/extra"], [root, cache], root))
        self.assertFalse(h.roots_match([], [root, cache], root))

    def test_role_pass(self):
        r = self.role()
        with patch.object(self, "call", create=True, return_value=r):
            self.go()
        self.codex.assert_called_once()

    def test_policy_fail_closed(self):
        cases = [
            ("qa", "approvalPolicy", "on-request"),
            (
                "qa",
                "sandbox",
                {
                    "type": "workspaceWrite",
                    "networkAccess": True,
                    "writableRoots": [h.PROJECT],
                },
            ),
            ("sre", "approvalPolicy", "never"),
            ("sre", "sandbox", {"type": "dangerFullAccess"}),
            (
                "sre",
                "sandbox",
                {
                    "type": "workspaceWrite",
                    "networkAccess": False,
                    "writableRoots": [h.PROJECT],
                },
            ),
            (
                "sre",
                "sandbox",
                {
                    "type": "workspaceWrite",
                    "networkAccess": True,
                    "writableRoots": [h.PROJECT, "/tmp/unexpected"],
                },
            ),
            ("sre", "approvalsReviewer", "user"),
            ("sre", "approvalsReviewer", None),
            ("release", "approvalPolicy", "never"),
            (
                "release",
                "sandbox",
                {
                    "type": "workspaceWrite",
                    "networkAccess": True,
                    "writableRoots": [h.PROJECT],
                },
            ),
            ("release", "approvalsReviewer", None),
        ]
        for name, field, value in cases:
            with self.subTest(role=name, field=field, value=value):
                r = self.role(name)
                self.job["next"] = 200
                r[field] = value
                with (
                    patch.object(self, "call", create=True, return_value=r),
                    self.assertRaises(RuntimeError),
                ):
                    self.go()
                self.codex.assert_not_called()
                self.assertIsNone(self.job["pending"])

    def test_both_roles_request_auto_review_with_sandbox(self):
        for role, thread in h.QSUITE_ROLES.items():
            with self.subTest(role=role):
                response = self.role(role)
                expected_mode = "danger-full-access" if h.is_dev_role(role) else "workspace-write"
                expected_policy = "never" if h.is_dev_role(role) else "on-request"
                with patch.object(
                    self, "call", create=True, return_value=response
                ) as rpc:
                    h.check_role(self.job, self)
                rpc.assert_any_call(
                    "thread/resume",
                    threadId=thread,
                    excludeTurns=True,
                    sandbox=expected_mode,
                    approvalPolicy=expected_policy,
                    approvalsReviewer="auto_review",
                )

    def test_no_reviewer_rejects_without_queueing(self):
        response = self.role("release")
        del response["approvalsReviewer"]
        with (
            patch.object(self, "call", create=True, return_value=response),
            self.assertRaises(RuntimeError),
        ):
            self.go()
        self.codex.assert_not_called()
        self.assertIsNone(self.job["pending"])
        self.assertEqual(self.job["sent"], 0)

    def test_other_jobs_do_not_override_reviewer(self):
        with patch.object(self, "call", create=True) as rpc:
            h.check_role(self.job, self)
        rpc.assert_not_called()

    def test_rd_binding_is_not_interchangeable(self):
        self.role()
        self.job.update(name="rd2", thread=h.QSUITE_ROLES["rd"])
        with self.assertRaises(RuntimeError):
            self.go()
        self.codex.assert_not_called()

    def test_load_config_dynamic_rd(self):
        base_threads = {
            "rd": "00000000-0000-4000-8000-000000000001",
            "rd2": "00000000-0000-4000-8000-000000000002",
            "rd3": "00000000-0000-4000-8000-000000000007",
            "rd4": "00000000-0000-4000-8000-000000000008",
            "qa": "00000000-0000-4000-8000-000000000003",
            "sre": "00000000-0000-4000-8000-000000000004",
            "release": "00000000-0000-4000-8000-000000000005",
            "alerts": "00000000-0000-4000-8000-000000000006",
        }
        cfg = {
            "project": str(self.root),
            "threads": base_threads,
            "interval_seconds": 300,
            "approval_timeout_seconds": 600,
        }
        cfg_file = self.root / "devbox.json"
        cfg_file.write_text(json.dumps(cfg))
        loaded = h.load_config(cfg_file)
        self.assertEqual(
            list(loaded["threads"]),
            ["rd", "rd2", "rd3", "rd4", "qa", "sre", "release", "alerts"],
        )
        for bad in (
            {k: v for k, v in base_threads.items() if k != "rd2"},
            base_threads | {"rd9": "00000000-0000-4000-8000-000000000009"},
        ):
            cfg_file.write_text(json.dumps(cfg | {"threads": bad}))
            with self.assertRaises(ValueError):
                h.load_config(cfg_file)

    def test_wrong_role(self):
        self.role()
        self.job["thread"] = h.QSUITE_ROLES["sre"]
        with self.assertRaises(RuntimeError):
            self.go()
        self.codex.assert_not_called()

    def test_busy(self):
        self.phase = "active"
        self.go()
        self.codex.assert_not_called()
        self.assertEqual(self.job["next"], 260)

    def test_unfinished_turn(self):
        self.phase = "notLoaded"
        self.turns[0]["status"] = "inProgress"
        self.go()
        self.codex.assert_not_called()

    def test_pending_no_replay(self):
        self.go()
        self.job = h.get_job("smoke")
        self.go(400)
        self.assertTrue(self.job["pending"]["uncertain"])
        self.codex.assert_called_once()

    def test_backlog_collapse(self):
        self.go(2300)
        self.assertEqual(self.job["next"], 2360)
        self.codex.assert_called_once()

    def test_completed(self):
        self.go()
        self.reply()
        self.go(216)
        self.go(221)
        self.assertIsNone(self.job["pending"])
        self.assertEqual(self.job["completed"], 1)

    def test_inflight(self):
        self.go()
        self.reply("inProgress")
        self.go(266)
        self.assertEqual(self.job["pending"]["turn"], "answer")
        self.codex.assert_called_once()

    def test_interrupted(self):
        self.go()
        self.reply("interrupted")
        self.go(215)
        self.assertIsNone(self.job["pending"])
        self.assertEqual(self.job["failures"], 1)

    def test_not_our_turn(self):
        self.go()
        self.reply()
        self.turns[0]["items"][0]["content"][0]["text"] = "other"
        self.go(275)
        self.codex.assert_called_once()
        self.assertIsNotNone(self.job["pending"])

    def test_skip_paused(self):
        self.job["enabled"] = False
        self.go()
        self.codex.assert_not_called()

    def test_limit(self):
        self.job["limit"] = 1
        self.go()
        self.reply()
        self.go(250)
        self.go(300)
        self.codex.assert_called_once()
        self.assertFalse(self.job["enabled"])

    def test_queue_error(self):
        self.codex.return_value.returncode = 1
        with self.assertRaises(RuntimeError):
            self.go()
        self.go(265)
        self.codex.assert_called_once()

    def test_overlap(self):
        with h.locked(), self.assertRaises(BlockingIOError), h.locked():
            pass

    def test_name(self):
        with self.assertRaises(ValueError):
            h.file_for("../escape")

    def test_reject_mismatch(self):
        c = h.Client("unused")
        with (
            patch.object(
                c, "call", return_value={"thread": {"id": self.id, "cwd": "/tmp"}}
            ),
            self.assertRaises(RuntimeError),
        ):
            c.snapshot(self.job)

    def test_log_no_prompt(self):
        self.job["prompt"] = "private prompt sentinel"
        self.go()
        self.assertNotIn(self.job["prompt"], (h.LOGS / "smoke.jsonl").read_text())
        self.assertEqual(
            json.loads((h.JOBS / "smoke.json").read_text())["thread"], self.id
        )


if __name__ == "__main__":
    unittest.main()
