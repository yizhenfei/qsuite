import contextlib
import io
import tempfile
import unittest
import uuid
from pathlib import Path
from unittest.mock import patch

import approval_watch as a
import heartbeat as h


class Server:
    def __init__(self):
        self.states = {v: "idle" for v in [*h.QSUITE_ROLES.values(), a.INBOX]}
        self.turn = str(uuid.uuid4())
        self.acks = []
        self.cmd = "/bin/bash -lc '/usr/local/bin/qsuite-ops inspect secret@example.org'"
        self.fail_detail = False
        self.wrong = False

    def call(self, method, threadId, **kw):
        if method == "thread/read":
            state = self.states[threadId]
            if state == "offline":
                raise OSError("offline")
            flags = [] if state in ("active", "idle", "notLoaded") else [state]
            return {
                "thread": {
                    "id": threadId,
                    "cwd": "/other" if self.wrong else a.PROJECT,
                    "status": {
                        "type": "active" if flags else state,
                        "activeFlags": flags,
                    },
                }
            }
        if method == "thread/turns/list":
            if threadId == a.INBOX:
                return {"data": self.acks}
            return {"data": [{"id": self.turn, "status": "inProgress"}]}
        if method == "thread/items/list":
            if self.fail_detail:
                raise RuntimeError("no info")
            return {
                "data": [
                    {
                        "item": {
                            "type": "commandExecution",
                            "command": self.cmd,
                            "status": "inProgress",
                        }
                    }
                ]
            }
        raise AssertionError(method)


class TestAlerts(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.enterContext(patch.object(h, "DATA", self.root))
        self.s = Server()
        self.d = a.empty()
        self.now = 1700000000
        self.out = self.enterContext(contextlib.redirect_stdout(io.StringIO()))
        self.enterContext(contextlib.redirect_stderr(io.StringIO()))
        self.send = self.enterContext(patch.object(h, "codex"))
        self.send.return_value.returncode = 0
        self.jobs = {
            k: {"thread": v, "project": a.PROJECT, "enabled": True}
            for k, v in h.QSUITE_ROLES.items()
        }
        self.enterContext(patch.object(h, "get_job", side_effect=self.jobs.__getitem__))
        self.tid = h.QSUITE_ROLES["qa"]
        self.s.states[self.tid] = "waitingOnApproval"

    def at(self, sec, deliver=True):
        when = self.now + sec
        with patch.object(a.time, "time", return_value=when):
            a.scan(self.s, self.d)
            a.save(self.d)
            if deliver:
                a.flush(self.s, self.d, when)
        self.d = a.load()

    def ack(self):
        e = self.d["outbox"][0]
        self.s.acks.append(
            {
                "items": [
                    {
                        "type": "userMessage",
                        "content": [{"type": "text", "text": a.notice(e)}],
                    }
                ]
            }
        )

    def test_exact_threshold(self):
        self.at(0)
        self.at(599)
        self.send.assert_not_called()
        self.at(600)
        self.send.assert_called_once()
        self.assertEqual(self.send.call_args.args[5], a.INBOX)
        self.assertIn("10 分钟", self.send.call_args.args[-1])
        self.assertNotIn(a.INBOX, h.QSUITE_ROLES.values())

    def test_restarts_and_dedup(self):
        self.at(0)
        self.at(601)
        self.ack()
        self.at(617)
        self.at(3200)
        self.send.assert_called_once()
        self.assertEqual(self.d["outbox"], [])
        self.assertTrue(h.approval_wait("qa")["alerted"])
        self.assertEqual(a.state_path().stat().st_mode & 0o777, 0o600)

    def test_clear_then_second_wait(self):
        self.at(0)
        self.at(600)
        self.ack()
        self.at(616)
        self.s.states[self.tid] = "active"
        self.at(631)
        self.assertEqual(self.send.call_count, 2)
        self.assertIn("不再等待审批", self.send.call_args.args[-1])
        self.assertEqual(self.d["open"], {})
        self.ack()
        self.at(650)
        self.s.states[self.tid] = "waitingOnApproval"
        self.at(660)
        self.at(1260)
        self.assertEqual(self.send.call_count, 3)

    def test_short_wait(self):
        self.at(0)
        self.s.states[self.tid] = "idle"
        self.at(180)
        self.at(900)
        self.send.assert_not_called()
        self.assertFalse(self.d["open"])

    def test_regular_activity(self):
        self.s.states[self.tid] = "active"
        self.s.states[h.QSUITE_ROLES["sre"]] = "waitingOnUserInput"
        self.at(0)
        self.at(99999)
        self.send.assert_not_called()
        self.assertFalse(self.d["open"])

    def test_disabled_only_finishes_inflight(self):
        self.jobs["qa"]["enabled"] = False
        self.at(0)
        self.assertFalse(self.d["open"])
        self.jobs["qa"]["pending"] = {"turn": self.s.turn}
        self.at(10)
        self.at(610)
        self.send.assert_called_once()

    def test_changed_turn_restarts(self):
        self.at(0)
        self.s.turn = str(uuid.uuid4())
        self.at(695)
        self.send.assert_not_called()
        self.at(1295)
        self.send.assert_called_once()

    def test_unavailable_not_a_recovery(self):
        self.at(0)
        self.at(601)
        self.ack()
        self.s.states[self.tid] = "offline"
        self.at(650)
        self.assertIn("qa", self.d["open"])
        self.send.assert_called_once()

    def test_detail_redaction(self):
        self.at(0)
        self.at(602)
        info = (
            self.out.getvalue() + a.state_path().read_text() + str(self.send.call_args)
        )
        self.assertIn("QSuite inspect", info)
        self.assertNotIn("secret", info)
        self.assertNotIn("example.org", info)
        self.assertEqual(a.command_type("gh issue list --token abc"), "GitHub 命令")
        self.assertNotIn("opaque", a.command_type("opaque arg"))

    def test_missing_detail(self):
        self.s.fail_detail = True
        self.at(0)
        self.at(600)
        self.assertIn(a.UNKNOWN, self.send.call_args.args[-1])

    def test_failed_delivery_retry(self):
        self.send.return_value.returncode = 1
        self.at(0)
        self.at(600)
        self.at(605)
        self.send.assert_called_once()
        self.send.return_value.returncode = 0
        self.at(630)
        self.ack()
        self.at(645)
        self.assertFalse(self.d["outbox"])
        self.assertEqual(self.send.call_count, 2)

    def test_busy_inbox_no_stale_alert(self):
        self.s.states[a.INBOX] = "active"
        self.at(0)
        self.at(660)
        self.s.states[self.tid] = "idle"
        self.s.states[a.INBOX] = "idle"
        self.at(675)
        self.assertFalse(self.d["outbox"])
        self.send.assert_not_called()

    def test_uncertain_delivery_no_duplicate(self):
        self.at(0)
        self.at(600)
        self.at(720)
        self.at(900)
        self.send.assert_called_once()
        self.assertFalse(self.d["outbox"])
        self.assertEqual(self.d["history"][-1]["event"], "approval_notice_unconfirmed")

    def test_release_alert(self):
        self.assertIn("release", h.QSUITE_ROLES)
        self.assertIn("Release Manager", a.ROLE_NAME["release"])

    def test_multiple_roles(self):
        self.s.states[h.QSUITE_ROLES["sre"]] = "waitingOnApproval"
        self.at(0)
        self.at(600)
        self.ack()
        self.at(620)
        self.at(640)
        self.assertEqual(self.send.call_count, 2)
        self.assertEqual(set(self.d["open"]), {"qa", "sre"})

    def test_rd_agents_are_distinct(self):
        self.s.states[self.tid] = "idle"
        for role in ("rd", "rd2"):
            self.s.states[h.QSUITE_ROLES[role]] = "waitingOnApproval"
        self.at(0)
        self.at(600, False)
        self.assertEqual({e["role"] for e in self.d["outbox"]}, {"rd", "rd2"})
        self.assertIn(
            "RD 2", a.notice(next(e for e in self.d["outbox"] if e["role"] == "rd2"))
        )
        for role, label in (("rd3", "RD 3 · 开发与提测"), ("rd4", "RD 4 · 开发与提测")):
            event = {
                "role": role,
                "id": "0123456789abcdef",
                "kind": "waiting",
                "at": self.now + 600,
                "since": self.now,
                "category": "命令执行",
            }
            self.assertIn(label, a.notice(event))

    def test_bad_target(self):
        self.at(0)
        self.at(600, False)
        self.s.wrong = True
        with self.assertRaises(RuntimeError):
            a.flush(self.s, self.d, self.now + 601)
        self.send.assert_not_called()


if __name__ == "__main__":
    unittest.main()
