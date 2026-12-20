import argparse
import contextlib
import unittest
from unittest.mock import patch

if __package__:
    from . import release_manager as manager
else:
    import release_manager as manager

BASE = "a" * 64
TARGET = "b" * 64
BLOCK = "c" * 32
TRUSTED = {"owner"}


def request(kind="deploy", approved=False, baseline=False, block="-"):
    data = {
        "number": 77,
        "title": "Release review",
        "body": manager.key_for(kind, BASE, TARGET, block) + "\nEvidence",
        "state": "CLOSED" if approved else "OPEN",
        "stateReason": "COMPLETED" if approved else None,
        "author": {"login": "owner"},
        "labels": [{"name": "release"}, {"name": "status:needs-human"}],
        "comments": [],
    }
    for name, exists in (("release-approved", approved), ("release-baseline-qa", baseline)):
        if exists:
            data["comments"].append(
                {
                    "author": {"login": "owner"},
                    "body": f"<!-- issue-flow: {name} rev={manager.revision(data)} -->\nEvidence",
                }
            )
    return data


class PlanningTest(unittest.TestCase):
    def setUp(self):
        self.deny = patch.object(manager, "command", side_effect=AssertionError("external call forbidden"))
        self.deny.start()
        self.addCleanup(self.deny.stop)
        self.processes = patch.object(
            manager.subprocess, "run", side_effect=AssertionError("process forbidden")
        )
        self.processes.start()
        self.addCleanup(self.processes.stop)

    @contextlib.contextmanager
    def planning(self, *, state=None, risk="normal", legacy=None, review=None, ci=42, docs=False):
        actual = {
            "sha": BASE[:12],
            "busy": False,
            "blocked": False,
            "blocked_target": TARGET,
            "block_id": BLOCK,
            "image_matches": True,
        }
        actual.update(state or {})
        with contextlib.ExitStack() as stack:
            for name, result in [
                ("fetch_main", TARGET),
                ("resolve_base", BASE),
                ("trusted_logins", TRUSTED),
                ("find_request", review),
                ("load", None),
                ("release_requests", []),
                ("green_run", ci),
            ]:
                stack.enter_context(patch.object(manager, name, return_value=result))
            stack.enter_context(patch.object(manager.release_runtime, "deployed_state", return_value=actual))
            stack.enter_context(
                patch.object(manager.release_gate, "first_parent_steps", return_value=[TARGET])
            )
            gate = stack.enter_context(
                patch.object(
                    manager.release_gate,
                    "inspect_history",
                    side_effect=lambda *a, **kw: iter(
                        [
                            {
                                "manager_available": True,
                                "direct_paths": [],
                                "issues": [12],
                                "risk": risk,
                                "legacy": legacy or [],
                                "docs_only": docs,
                                "full_image": False,
                                "reasons": [],
                            }
                        ]
                    ),
                )
            )
            yield gate

    def test_plan_accepts_exact_normal_candidate_and_pinned_lock(self):
        with self.planning():
            result = manager.plan()
        self.assertEqual(result["target"], TARGET)
        self.assertEqual(result["status"], "ready")
        with self.planning(state={"busy": True, "blocked": True}):
            result = manager.plan(pinned=TARGET, previous=BASE[:12])
            with (
                patch.object(manager.release_gate, "first_parent_steps", return_value=["e" * 64]),
                self.assertRaisesRegex(ValueError, "first-parent"),
            ):
                manager.plan(pinned=TARGET, previous=BASE[:12])
        self.assertEqual(result["status"], "ready")
        with (
            self.planning(state={"busy": True, "blocked": True, "blocked_target": BASE}),
            self.assertRaises(ValueError),
        ):
            manager.plan(pinned=TARGET, previous=BASE[:12])

    def test_busy_idle_docs_and_image_mismatch_do_not_deploy(self):
        for state, expected in (({"busy": True}, "busy"), ({"image_matches": False}, "version_mismatch")):
            with self.subTest(expected=expected), self.planning(state=state) as gate:
                self.assertEqual(manager.plan()["status"], expected)
                gate.assert_not_called()
        with self.planning() as gate, patch.object(manager, "resolve_base", return_value=TARGET):
            self.assertEqual(manager.plan()["status"], "idle")
            gate.assert_not_called()
        with self.planning(docs=True):
            self.assertEqual(manager.plan()["status"], "docs_only")
        with self.planning(ci=None):
            self.assertEqual(manager.plan()["status"], "waiting_ci")

    def test_review_and_legacy_need_separate_records(self):
        with self.planning(risk="review"):
            self.assertEqual(manager.plan()["status"], "needs_review")
        with self.planning(risk="review", review=request(approved=True)):
            self.assertEqual(manager.plan()["status"], "ready")
        with self.planning(legacy=[TARGET], review=request(approved=True)):
            self.assertEqual(manager.plan()["status"], "baseline_qa_required")
        with self.planning(legacy=[TARGET], review=request(baseline=True)):
            self.assertEqual(manager.plan()["status"], "needs_review")
        with self.planning(legacy=[TARGET], review=request(approved=True, baseline=True)):
            self.assertEqual(manager.plan()["status"], "ready")
        data = request(approved=True)
        data["body"] += "\nChanged material"
        with self.planning(risk="review", review=data):
            self.assertEqual(manager.plan()["status"], "needs_review")

    def test_existing_request_prevents_automatic_normal_release(self):
        with self.planning(review=request()):
            self.assertEqual(manager.plan()["status"], "needs_review")

    def test_pause_resume_approval_binds_failure_identity(self):
        data = request("resume", approved=True, block=BLOCK)
        with self.planning(
            state={"blocked": True, "mode": "paused", "failures": 2}, review=data
        ):
            result = manager.plan()
        self.assertEqual(result["status"], "resume_ready")
        self.assertEqual(result["request"], manager.key_for("resume", BASE, TARGET, BLOCK))
        with self.planning(
            state={"blocked": True, "mode": "paused", "failures": 2, "image_matches": False, "image_id_matches": True},
            review=data,
        ):
            self.assertEqual(manager.plan()["status"], "resume_ready")
        with self.planning(
            state={"blocked": True, "mode": "paused", "failures": 2, "image_matches": False, "image_id_matches": False},
            review=data,
        ):
            self.assertEqual(manager.plan()["status"], "paused")
        with (
            self.planning(state={"blocked": True, "mode": "paused", "failures": 2}, review=None),
            patch.object(manager, "find_request") as find,
        ):
            find.return_value = None
            self.assertEqual(manager.plan()["status"], "paused")
            self.assertEqual(find.call_args.args[0], manager.key_for("resume", BASE, TARGET, BLOCK))

    def test_degraded_auto_heal_and_drift_rejection(self):
        failed = "f" * 64
        with self.planning(
            state={
                "blocked": True,
                "blocked_target": failed,
                "mode": "degraded",
                "failures": 1,
                "image_matches": False,
                "image_id_matches": True,
            },
            review=None,
        ):
            result = manager.plan()
        self.assertEqual(result["status"], "ready")
        self.assertEqual(result["target"], TARGET)
        self.assertTrue(result["auto_heal"])
        self.assertEqual(result["prior_failures"], 1)
        with self.planning(
            state={
                "blocked": True,
                "blocked_target": failed,
                "mode": "degraded",
                "failures": 1,
                "image_matches": False,
                "image_id_matches": False,
            },
            review=None,
        ):
            self.assertEqual(manager.plan()["status"], "version_mismatch")

    def test_ci_requires_current_push_workflow_and_all_four_exact_jobs(self):
        run = {
            "id": 42,
            "head_sha": TARGET,
            "head_branch": "main",
            "event": "push",
            "path": ".github/workflows/ci.yml",
            "head_repository": {"full_name": manager.REPO},
            "status": "completed",
            "conclusion": "success",
        }
        jobs = [
            {"name": name, "head_sha": TARGET, "status": "completed", "conclusion": "success"}
            for name in manager.CI_JOBS
        ]
        with patch.object(manager, "api", side_effect=[{"workflow_runs": [run]}, {"jobs": jobs}]):
            self.assertEqual(manager.green_run(TARGET), 42)
        changes = [
            {"status": "in_progress", "conclusion": None},
            {"path": ".github/workflows/other.yml"},
            {"event": "pull_request"},
            {"head_sha": BASE},
            {"head_branch": "rd"},
            {"head_repository": {"full_name": "untrusted/repo"}},
        ]
        for changeset in changes:
            with (
                self.subTest(changeset=changeset),
                patch.object(manager, "api", return_value={"workflow_runs": [dict(run, **changeset)]}),
            ):
                self.assertIsNone(manager.green_run(TARGET))
        for outcome in ("failure", "cancelled"):
            with (
                patch.object(
                    manager,
                    "api",
                    return_value={"workflow_runs": [run, dict(run, id=43, conclusion=outcome)]},
                ),
                self.assertRaisesRegex(ValueError, "Main CI run 43 did not pass"),
            ):
                manager.green_run(TARGET)
        for bad in (
            jobs[:-1],
            [dict(job, head_sha=BASE) for job in jobs],
            [dict(job, conclusion="skipped") for job in jobs],
        ):
            with (
                self.subTest(jobs=bad),
                patch.object(manager, "api", side_effect=[{"workflow_runs": [run]}, {"jobs": bad}]),
                self.assertRaisesRegex(ValueError, "lacks successful required jobs"),
            ):
                manager.green_run(TARGET)

    def test_request_review_is_idempotent_and_rechecks_changed_target(self):
        args = argparse.Namespace(target=TARGET, body_file="unused")
        plan = {"target": TARGET, "base": BASE, "status": "needs_review", "review": 77}
        with patch.object(manager, "plan", return_value=plan):
            self.assertEqual(manager.request_review(args)["status"], "already_requested")
        with (
            patch.object(manager, "plan", return_value=dict(plan, target=BASE)),
            self.assertRaises(ValueError),
        ):
            manager.request_review(args)
        plan.update(review=None, request=manager.key_for("deploy", BASE, TARGET))
        with (
            patch.object(manager, "plan", return_value=plan),
            patch.object(manager, "read_body", return_value="Evidence"),
            patch.object(manager, "command", return_value='[{"name": "release"}]'),
            patch.object(manager, "trusted_logins", return_value=TRUSTED),
            patch.object(manager, "find_request", return_value=request()),
            self.assertRaises(ValueError),
        ):
            manager.request_review(args)

    def test_empty_label_result_does_not_prevent_review_creation(self):
        args = argparse.Namespace(target=TARGET, body_file="unused")
        plan = {
            "target": TARGET,
            "base": BASE,
            "status": "degraded",
            "review": None,
            "request": manager.key_for("deploy", BASE, TARGET),
        }
        with (
            patch.object(manager, "plan", return_value=plan),
            patch.object(manager, "read_body", return_value="Unexpected risk"),
            patch.object(manager, "trusted_logins", return_value=TRUSTED),
            patch.object(manager, "find_request", return_value=None),
            patch.object(manager, "command", side_effect=["", "", "review-url"]) as command,
        ):
            self.assertEqual(manager.request_review(args)["status"], "requested")
            self.assertEqual(command.call_args_list[1].args[:4], ("gh", "label", "create", "release"))
            self.assertIn("Unexpected risk", command.call_args.kwargs["content"])

    def test_review_lookup_rejects_duplicate_and_changed_requests(self):
        data = request()
        key = manager.key_for("deploy", BASE, TARGET)
        candidate = {"number": 77, "body": data["body"], "author": {"login": "owner"}}
        with (
            patch.object(manager, "gh_json", return_value=[candidate, dict(candidate, number=78)]),
            self.assertRaises(ValueError),
        ):
            manager.find_request(key, TRUSTED)
        changed = dict(data, body=manager.key_for("resume", BASE, TARGET, BLOCK) + "\nChanged request")
        with (
            patch.object(manager, "gh_json", return_value=[candidate]),
            patch.object(manager, "get_issue", return_value=changed),
            self.assertRaises(ValueError),
        ):
            manager.find_request(key, TRUSTED)
        with patch.object(manager, "gh_json", return_value=[dict(candidate, author={"login": "outsider"})]):
            self.assertIsNone(manager.find_request(key, TRUSTED))

    def test_record_decision_uses_bound_flow_and_keeps_human_evidence(self):
        data = request()
        args = argparse.Namespace(number=77, rev=manager.revision(data), body_file="unused", action="approve")
        with (
            patch.object(manager, "get_issue", return_value=data),
            patch.object(manager, "trusted_logins", return_value=TRUSTED),
            patch.object(manager, "read_body", return_value="Explicit human decision"),
            patch.object(manager.release_gate, "inspect_range", return_value={"legacy": []}),
            patch.object(manager, "command", return_value="") as command,
        ):
            self.assertEqual(manager.record_decision(args)["status"], "approved")
            self.assertEqual(command.call_args.args[:3], (str(manager.FLOW), "approve-release", "77"))
            self.assertEqual(command.call_args.kwargs["content"], "Explicit human decision")
        args.rev = "0" * 12
        with (
            patch.object(manager, "get_issue", return_value=data),
            patch.object(manager, "trusted_logins", return_value=TRUSTED),
            self.assertRaises(ValueError),
        ):
            manager.record_decision(args)

    def test_legacy_requires_exact_clean_qa_candidate_and_ci(self):
        data = request()
        args = argparse.Namespace(
            number=77, rev=manager.revision(data), body_file="unused", action="attest-baseline"
        )
        with contextlib.ExitStack() as stack:
            stack.enter_context(patch.object(manager, "get_issue", return_value=data))
            stack.enter_context(patch.object(manager, "trusted_logins", return_value=TRUSTED))
            stack.enter_context(patch.object(manager, "read_body", return_value="Independent QA evidence"))
            stack.enter_context(
                patch.object(manager.release_gate, "inspect_range", return_value={"legacy": [TARGET]})
            )
            stack.enter_context(patch.object(manager, "green_run", return_value=42))
            stack.enter_context(patch.object(manager, "git", side_effect=[TARGET, ""]))
            command = stack.enter_context(patch.object(manager, "command", return_value=""))
            self.assertEqual(manager.record_decision(args)["status"], "attested")
            self.assertIn("release-baseline-qa", command.call_args.kwargs["content"])
        args.action = "approve"
        with (
            patch.object(manager, "get_issue", return_value=data),
            patch.object(manager, "trusted_logins", return_value=TRUSTED),
            patch.object(manager, "read_body", return_value="Approved"),
            patch.object(manager.release_gate, "inspect_range", return_value={"legacy": [TARGET]}),
            self.assertRaises(ValueError),
        ):
            manager.record_decision(args)


if __name__ == "__main__":
    unittest.main()
