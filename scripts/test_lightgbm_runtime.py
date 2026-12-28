"""Offline release evidence tests. No GitHub, Docker, SSH or registry calls."""

import hashlib
import json
import subprocess
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

from scripts import verify_lightgbm as gate

TAG = "a" * 12
COMMIT = "a" * 64
REPOS = ["qsuite", "qsuite-worker"]
DIGEST = "sha256:" + "b" * 64


def proof(tag=TAG):
    return {
        "build_id": f"{tag}-linux-x86_64",
        "lightgbm_sha256": gate.LIGHTGBM,
        "libgomp_sha256": gate.LIBGOMP,
        "predictions_verified": 64,
    }


class RuntimeGateTest(unittest.TestCase):
    def test_ci_requires_an_actual_probe_and_exact_checkout(self):
        env = {"GITHUB_SHA": COMMIT, "GITHUB_RUN_ID": "18"}
        with patch.dict(gate.os.environ, env), patch.object(gate, "output") as run:
            run.side_effect = [COMMIT, json.dumps(proof("dev"))]
            self.assertEqual(gate.ci_probe("qworker"), {"commit": COMMIT, "run": 18, "runtime": proof("dev")})
            run.assert_called_with("qworker", "check-lightgbm")
            for missing in ["", "{}", json.dumps(proof("dev") | {"predictions_verified": 0})]:
                run.side_effect = [COMMIT, missing]
                with self.assertRaises(ValueError):
                    gate.ci_probe("qworker")
            run.side_effect = ["other"]
            with self.assertRaisesRegex(ValueError, "checkout"):
                gate.ci_probe("qworker")

    def test_only_matching_main_push_artifact_is_accepted(self):
        run = {"headSha": COMMIT, "headBranch": "main", "databaseId": 18, "status": "completed",
               "conclusion": "success", "event": "push"}
        record = {"commit": COMMIT, "run": 18, "runtime": proof("dev")}

        def fake_gh(*args):
            if args[2] == "list":
                return json.dumps([run])
            self.assertEqual(args[2:6], ("download", "18", "--name", "lightgbm-runtime"))
            (Path(args[-1]) / "lightgbm-runtime.json").write_text(json.dumps(record), encoding="utf-8")

        with patch.object(gate, "output", fake_gh):
            self.assertEqual(gate.release_ci(COMMIT), record)
            for key, bad in [("run", 17), ("commit", "other"), ("runtime", proof("dev") | {"libgomp_sha256": ""})]:
                with patch.dict(record, {key: bad}), self.assertRaises(ValueError):
                    gate.release_ci(COMMIT)
            for key, bad in [("headSha", "other"), ("headBranch", "dev"), ("event", "pull_request"), ("conclusion", "failure")]:
                with patch.dict(run, {key: bad}), self.assertRaises(ValueError):
                    gate.release_ci(COMMIT)
            with patch.dict(run, {"conclusion": "failure"}):
                self.assertEqual(gate.release_ci(COMMIT, "1"), record)
        for skip in ("0", "1"):
            with patch.object(gate, "output", side_effect=[json.dumps([run]), ""]), self.assertRaises(FileNotFoundError):
                gate.release_ci(COMMIT, skip)

    def test_missing_or_changed_registry_digest_stops_before_execution(self):
        response = MagicMock()
        response.read.return_value = b"manifest"
        digest = "sha256:" + hashlib.sha256(b"manifest").hexdigest()
        with patch.object(gate.urllib.request, "build_opener") as opener:
            opener.return_value.open.return_value.__enter__.return_value = response
            for headers in [{}, {"Docker-Content-Digest": DIGEST}]:
                response.headers = headers
                with self.assertRaisesRegex(ValueError, "digest"):
                    gate.registry_digest(REPOS[0], TAG)
            response.headers = {"Docker-Content-Digest": digest}
            self.assertEqual(gate.registry_digest(REPOS[0], TAG), digest)

    def test_both_runtime_images_are_exercised_by_digest(self):
        with patch.object(gate, "registry_digest", return_value=DIGEST), patch.object(gate, "output") as run:
            run.return_value = json.dumps(proof())
            records = gate.images(TAG, REPOS)
            self.assertEqual(gate.confirm(records, TAG, REPOS), records)
            self.assertEqual(run.call_count, 2)
            for repo, call in zip(REPOS, run.call_args_list, strict=True):
                self.assertIn("--pull=never", call.args)
                self.assertIn("--network=none", call.args)
                self.assertEqual(call.args[-2:], (f"127.0.0.1:5000/{repo}@{DIGEST}", "check-lightgbm"))
            for invalid in [[], records[:1], records[::-1], [records[0], records[0]]]:
                with self.assertRaises(ValueError):
                    gate.confirm(invalid, TAG, REPOS)
            for key in proof():
                run.side_effect = [json.dumps(proof()), json.dumps(proof() | {key: "wrong"})]
                with self.assertRaisesRegex(ValueError, "mismatch"):
                    gate.images(TAG, REPOS)
            run.side_effect = subprocess.CalledProcessError(1, "docker")
            with self.assertRaises(subprocess.CalledProcessError):
                gate.images(TAG, REPOS)

    def test_release_gates_precede_remote_side_effects_and_backup(self):
        script = (Path(__file__).parent / "deploy-prod.sh").read_text(encoding="utf-8")
        ci = script.index('verify_lightgbm.py" release-ci')
        self.assertLess(script.index('CI_VERIFIED=1\n  fi'), ci)
        self.assertLess(ci, script.index("  read_remote_baseline\n", ci))
        check = script.index("python3 - images")
        self.assertLess(script.rindex('verify_repo_tags "${WORKER_REPO}" "${CURRENT_SHA}"\n'), check)
        self.assertLess(check, script.index('verify_lightgbm.py" confirm'))
        self.assertLess(script.index('verify_lightgbm.py" confirm'), script.index('update_remote_release_progress "backing_up"'))
