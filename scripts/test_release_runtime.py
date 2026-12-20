import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

try:
    from . import release_runtime as runtime
except ImportError:
    import release_runtime as runtime


class ReleaseRuntimeTest(unittest.TestCase):
    target = "a" * 64
    previous = "b" * 12

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        (self.root / ".last_deployed_sha").write_text(self.previous)
        self.bin = self.root / "bin"
        self.bin.mkdir()
        docker = self.bin / "docker"
        docker.write_text(
            '#!/bin/sh\ncase "$*" in *State.Running*) printf "true\\n" ;; *) printf "sha256:image\\n" ;; esac\n'
        )
        docker.chmod(0o700)
        self.program = runtime.REMOTE.replace("Path('/data/qsuite')", f"Path({str(self.root)!r})")

    def start(self, request):
        proc = subprocess.Popen(
            [sys.executable, "-I", "-B", "-c", self.program],
            text=True,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env={**os.environ, "PATH": str(self.bin) + ":" + os.environ["PATH"]},
        )
        self.addCleanup(self.stop, proc)
        proc.stdin.write(json.dumps(request) + "\n")
        proc.stdin.flush()
        return proc, json.loads(proc.stdout.readline())

    def stop(self, proc):
        if not proc.stdin.closed:
            proc.stdin.close()
        try:
            proc.wait(timeout=3)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=3)
        proc.stdout.close()
        proc.stderr.close()

    def exchange(self, proc, op):
        proc.stdin.write(json.dumps({"op": op}) + "\n")
        proc.stdin.flush()
        return json.loads(proc.stdout.readline())

    def locked(self):
        return self.start({"op": "lock", "previous": self.previous, "target": self.target, "token": "t"})

    def test_guard_requires_live_owner_and_current_token(self):
        proc, _ = self.locked()
        self.exchange(proc, "start")
        block = self.root / ".release-blocked.json"
        self.assertEqual(block.stat().st_mode & 0o777, 0o600)
        _, valid = self.start({"op": "guard", "previous": self.previous, "target": self.target, "token": "t"})
        self.assertTrue(valid["ok"])
        _, wrong = self.start(
            {"op": "guard", "previous": self.previous, "target": self.target, "token": "wrong"}
        )
        self.assertIn("error", wrong)
        self.stop(proc)
        _, stale = self.start({"op": "guard", "previous": self.previous, "target": self.target, "token": "t"})
        self.assertIn("error", stale)

    def test_stopped_container_never_matches_and_environment_is_filtered(self):
        docker = self.bin / "docker"
        docker.write_text(
            '#!/bin/sh\ncase "$*" in *State.Running*) echo false ;; *) echo sha256:image ;; esac\n'
        )
        _, reply = self.start({"op": "state"})
        self.assertFalse(reply["image_matches"])
        self.assertTrue(reply["image_id_matches"])
        self.assertFalse(reply["running"])
        _, paused = self.start({"op": "pause", "target": "b" * 64})
        self.assertTrue(paused["blocked"])
        self.assertEqual(paused["mode"], "paused")
        self.assertEqual(paused["failures"], 2)
        _, cleared = self.start({"op": "clear", "target": "b" * 64, "block_id": paused["block_id"]})
        self.assertTrue(cleared["ok"])
        self.assertEqual(cleared["mode"], "degraded")
        _, state = self.start({"op": "state"})
        self.assertEqual(state["mode"], "degraded")
        self.assertEqual(state["failures"], 1)
        # Image drift (different image ID) still rejects clear.
        docker.write_text(
            '#!/bin/sh\ncase "$*" in *State.Running*) echo false ;; *image\\ inspect*) echo sha256:expected ;; *) echo sha256:drifted ;; esac\n'
        )
        _, drifted = self.start({"op": "clear", "target": "b" * 64, "block_id": state["block_id"]})
        self.assertIn("error", drifted)
        with patch.dict(
            os.environ,
            {
                "QSUITE_TOKEN": "private",
                "AWS_SECRET_ACCESS_KEY": "private",
                "GH_TOKEN": "private",
                "DEPLOY_SSH_TARGET": "elsewhere",
            },
        ):
            clean = runtime.clean_environment()
            self.assertNotIn("private", json.dumps(clean))
            self.assertNotIn("elsewhere", json.dumps(clean))
            self.assertIn("PATH", clean)

    def test_two_tier_degraded_auto_heal_and_second_failure_pause(self):
        docker = self.bin / "docker"
        # Simulate crashed container with matching image ID.
        docker.write_text(
            '#!/bin/sh\ncase "$*" in *State.Running*) echo false ;; *) echo sha256:image ;; esac\n'
        )
        # Legacy block file without mode/failures defaults conservatively to paused/2.
        (self.root / ".release-blocked.json").write_text(
            json.dumps({"target": self.target, "previous": self.previous, "block_id": "1" * 32, "token": None})
        )
        _, legacy = self.start({"op": "state"})
        self.assertEqual(legacy["mode"], "paused")
        self.assertEqual(legacy["failures"], 2)
        (self.root / ".release-blocked.json").unlink()
        # First failure -> degraded (failures=1) even if process crashes before block/complete.
        _, paused1 = self.start({"op": "pause", "target": "b" * 64, "failures": 1})
        self.assertEqual((paused1["mode"], paused1["failures"]), ("degraded", 1))
        # Retrying the same failed target is refused.
        _, retry_same = self.start(
            {"op": "lock", "previous": self.previous, "target": "b" * 64, "token": "t", "allow_heal": True}
        )
        self.assertIn("error", retry_same)
        # Newer fix target requires allow_heal=True.
        _, no_flag = self.start(
            {"op": "lock", "previous": self.previous, "target": "c" * 64, "token": "t", "allow_heal": False}
        )
        self.assertIn("error", no_flag)
        proc, ready = self.start(
            {"op": "lock", "previous": self.previous, "target": "c" * 64, "token": "t", "allow_heal": True}
        )
        self.assertTrue(ready["ready"])
        self.assertTrue(self.exchange(proc, "start")["started"])
        _, guard_ok = self.start(
            {"op": "guard", "previous": self.previous, "target": "c" * 64, "token": "t"}
        )
        self.assertTrue(guard_ok["ok"])
        blocked = self.exchange(proc, "block")
        self.assertEqual((blocked["mode"], blocked["failures"]), ("paused", 2))
        self.stop(proc)
        # After 2nd consecutive failure, even allow_heal=True with another new commit is refused.
        _, hard = self.start(
            {"op": "lock", "previous": self.previous, "target": "d" * 64, "token": "t", "allow_heal": True}
        )
        self.assertIn("error", hard)

    def test_state_does_not_create_a_lock_or_pause_file(self):
        _, reply = self.start({"op": "state"})
        self.assertFalse(reply["busy"])
        self.assertFalse((self.root / ".release.lock").exists())
        self.assertFalse((self.root / ".release-blocked.json").exists())

    def test_lock_is_exclusive_without_persistent_block_before_deploy(self):
        first, reply = self.locked()
        self.assertTrue(reply["ready"])
        _, rejected = self.locked()
        self.assertIn("error", rejected)
        self.assertFalse((self.root / ".release-blocked.json").exists())
        self.stop(first)
        _, reply = self.locked()
        self.assertTrue(reply["ready"])

    def test_abandoned_deploy_preserves_pause_and_old_block_cannot_clear_new(self):
        proc, _ = self.locked()
        self.assertTrue(self.exchange(proc, "start")["started"])
        first = json.loads((self.root / ".release-blocked.json").read_text())
        self.stop(proc)
        _, rejected = self.locked()
        self.assertIn("error", rejected)
        _, rejected = self.start({"op": "clear", "target": self.target, "block_id": "stale"})
        self.assertIn("error", rejected)
        self.assertEqual(json.loads((self.root / ".release-blocked.json").read_text()), first)
        _, reply = self.start({"op": "clear", "target": self.target, "block_id": first["block_id"]})
        self.assertTrue(reply["ok"])

    def test_complete_only_after_exact_new_image_record(self):
        proc, _ = self.locked()
        self.exchange(proc, "start")
        self.assertIn("error", self.exchange(proc, "complete"))
        self.stop(proc)
        data = json.loads((self.root / ".release-blocked.json").read_text())
        self.start({"op": "clear", "target": self.target, "block_id": data["block_id"]})
        proc, _ = self.locked()
        self.exchange(proc, "start")
        (self.root / ".last_deployed_sha").write_text(self.target[:12])
        self.assertTrue(self.exchange(proc, "complete")["complete"])
        self.assertFalse((self.root / ".release-blocked.json").exists())

    def test_pause_requires_actual_current_version_and_new_id(self):
        _, rejected = self.start({"op": "pause", "target": self.target})
        self.assertIn("error", rejected)
        (self.root / ".last_deployed_sha").write_text(self.target[:12])
        _, paused = self.start({"op": "pause", "target": self.target})
        self.assertTrue(paused["blocked"])
        self.assertEqual(paused["blocked_target"], self.target)
        self.assertRegex(paused["block_id"], r"^[0-9a-f]{32}$")

    def test_retired_pull_deploy_and_release_help_are_offline(self):
        for name, args, expected in (
            ("pull-deploy.sh", [], 1),
            ("deploy-prod.sh", ["--help"], 0),
        ):
            with self.subTest(script=name):
                result = subprocess.run(
                    ["bash", str(Path(__file__).resolve().with_name(name)), *args],
                    cwd=self.root,
                    env={"PATH": "/usr/bin:/bin"},
                    text=True,
                    capture_output=True,
                    timeout=5,
                    check=False,
                )
                self.assertEqual(result.returncode, expected)
                self.assertIn("Release Manager", result.stdout + result.stderr)
                if args:
                    self.assertIn("--release-sha", result.stdout)
                    self.assertIn("--expected-previous", result.stdout)

    def test_build_only_never_connects_to_production(self):
        log_file = self.root / "docker.log"
        docker = self.bin / "docker"
        docker.write_text(
            f"""#!/bin/sh
echo "$@" >> "{log_file}"
for arg in "$@"; do
  case "$arg" in
    type=tar,dest=*)
      dest="${{arg#type=tar,dest=}}"
      printf 'tar' > "$dest"
      ;;
  esac
done
exit 0
"""
        )
        docker.chmod(0o700)
        ssh = self.bin / "ssh"
        marker = self.root / "ssh-called"
        ssh.write_text('#!/bin/sh\ntouch "' + str(marker) + '"\nexit 91\n')
        ssh.chmod(0o700)
        script = Path(__file__).with_name("deploy-prod.sh")
        for args, expected_terms in (
            (["--full-image", "--build-only", "--allow-dirty"], ("--target master-runtime", "--target worker-runtime")),
            (["--build-only", "--allow-dirty"], ("--target artifacts",)),
        ):
            log_file.write_text("")
            result = subprocess.run(
                ["bash", str(script), *args],
                env={**os.environ, "PATH": str(self.bin) + ":" + os.environ["PATH"]},
                capture_output=True,
                text=True,
                check=False,
                timeout=10,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            calls = log_file.read_text()
            for term in expected_terms:
                self.assertIn(term, calls)
        self.assertFalse(marker.exists())

    def test_remote_worker_launcher_exit_codes_and_pull_backoff(self):
        launcher = Path(__file__).resolve().parent.parent / "deploy" / "run-remote-worker.sh"
        cfg = self.root / "qworker.toml"
        cfg.write_text("[node]\nmaster='127.0.0.1:7879'\nauth_token='t'\n")
        state = self.root / "state"
        log_file = self.root / "worker.log"
        docker = self.bin / "docker"
        docker.write_text(
            f"""#!/bin/sh
cmd="$1"
echo "$*" >> "{log_file}"
n=0
if [ -f "{state}" ]; then n=$(cat "{state}"); fi
n=$((n + 1))
echo "$n" > "{state}"
case "$cmd" in
  pull)
    if [ "${{FAIL_FIRST_PULL:-0}}" = "1" ] && [ "$n" = "1" ]; then exit 1; fi
    exit 0
    ;;
  run)
    if [ -n "${{RUN_SEQUENCE:-}}" ]; then
      idx=$((n / 2))
      code=$(printf '%s' "$RUN_SEQUENCE" | awk -v i="$idx" '{{print $i}}')
      exit "${{code:-0}}"
    fi
    exit 0
    ;;
  stop)
    exit 0
    ;;
esac
"""
        )
        docker.chmod(0o700)
        base_env = {
            "PATH": str(self.bin) + ":" + os.environ["PATH"],
            "MASTER_PRIVATE_IP": "10.0.0.1",
            "QWORKER_CONFIG": str(cfg),
            "QWORKER_CACHE_DIR": str(self.root / "cache"),
            "QWORKER_PULL_DELAY_INIT": "1",
            "QWORKER_RUN_DELAY_INIT": "1",
            "QWORKER_PULL_BACKOFF_MAX": "1",
            "QWORKER_RUN_BACKOFF_MAX": "1",
            "QWORKER_MIN_HEALTHY_SECS": "0",
        }
        # Permanent config error (exit 1) stops retrying immediately.
        state.unlink(missing_ok=True)
        log_file.write_text("")
        res = subprocess.run(
            ["bash", str(launcher)],
            env={**base_env, "RUN_SEQUENCE": "1"},
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
        self.assertEqual(res.returncode, 1)
        lines = log_file.read_text().splitlines()
        self.assertEqual(sum(line.startswith("run ") for line in lines), 1)
        self.assertIn("10.0.0.1:5000/qsuite-worker:latest", lines[0])

        # Pull failure retries, exit 75 re-pulls, exit 0 drains cleanly.
        state.unlink(missing_ok=True)
        log_file.write_text("")
        res = subprocess.run(
            ["bash", str(launcher)],
            env={**base_env, "FAIL_FIRST_PULL": "1", "RUN_SEQUENCE": "75 0"},
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
        self.assertEqual(res.returncode, 0, res.stderr)
        lines = log_file.read_text().splitlines()
        self.assertEqual(sum(line.startswith("pull ") for line in lines), 3)
        self.assertEqual(sum(line.startswith("run ") for line in lines), 2)

    def test_direct_production_call_rejected_before_any_remote_or_build(self):
        marker = self.root / "external-called"
        for name in ("docker", "ssh", "scp"):
            file = self.bin / name
            file.write_text('#!/bin/sh\ntouch "' + str(marker) + '"\nexit 91\n')
            file.chmod(0o700)
        script = Path(__file__).with_name("deploy-prod.sh")
        result = subprocess.run(
            ["bash", str(script)],
            env={**os.environ, "PATH": str(self.bin) + ":" + os.environ["PATH"]},
            capture_output=True,
            text=True,
            check=False,
            timeout=10,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(marker.exists())

    def test_api_rejects_untrusted_target_before_remote_execution(self):
        with patch.object(runtime.subprocess, "run") as run:
            for target in ("main", ";touch /tmp/x", "a" * 12):
                with self.assertRaises(ValueError):
                    runtime.pause_current(target)
                with self.assertRaises(ValueError):
                    runtime.clear_block(target, "0" * 32)
            run.assert_not_called()

    def test_deploy_rejects_dirty_or_different_head_without_starting_remote(self):
        process = unittest.mock.Mock()
        release = runtime.Release(process, self.previous, self.target)
        for values in ([self.target + "\n", " M changed\n"], ["c" * 64 + "\n", ""]):
            with (
                patch.object(runtime.subprocess, "check_output", side_effect=values),
                patch.object(release, "exchange") as exchange,
            ):
                with self.assertRaises(RuntimeError):
                    release.deploy(self.root)
                exchange.assert_not_called()

    def test_deploy_uses_fixed_candidate_and_does_not_repeat(self):
        release = runtime.Release(unittest.mock.Mock(), self.previous, self.target)
        with (
            patch.object(runtime.subprocess, "check_output", side_effect=[self.target + "\n", ""]),
            patch.object(release, "exchange") as exchange,
            patch.object(runtime.subprocess, "run") as run,
        ):
            release.deploy(self.root, full_image=True)
            self.assertIs(run.call_args.kwargs["stdout"], runtime.sys.stderr)
            self.assertEqual(run.call_args.args[0][1], str(runtime.DEPLOY_SCRIPT))
            self.assertIn("--source-dir", run.call_args.args[0])
            self.assertIn(str(self.root.resolve()), run.call_args.args[0])
            self.assertIn("--full-image", run.call_args.args[0])
            self.assertIn(self.target, run.call_args.args[0])
            self.assertEqual(run.call_args.kwargs["env"]["QSUITE_RELEASE_TOKEN"], release.token)
            exchange.assert_called_once_with({"op": "start"})
        with (
            patch.object(runtime.subprocess, "check_output", side_effect=[self.target + "\n", ""]),
            self.assertRaises(RuntimeError),
        ):
            release.deploy(self.root)

    def test_backup_verify_checks_valid_corrupt_wal_and_missing(self):
        import sqlite3

        backups = self.root / "backups"
        daily = backups / "daily"
        weekly = backups / "weekly"
        program = runtime.BACKUP_VERIFY.replace(
            "Path('/data/qsuite/backups')", f"Path({str(backups)!r})"
        )

        def run_probe():
            proc = subprocess.run(
                [sys.executable, "-I", "-B", "-c", program],
                text=True,
                capture_output=True,
                check=False,
            )
            return proc.returncode, json.loads(proc.stdout)

        rc, data = run_probe()
        self.assertNotEqual(rc, 0)
        self.assertEqual(data["reason"], "daily_backup_dir_missing")

        daily.mkdir(parents=True)
        weekly.mkdir(parents=True)
        rc, data = run_probe()
        self.assertNotEqual(rc, 0)
        self.assertEqual(data["reason"], "no_daily_backup_found")

        db = daily / "qsuite-2026-12-20.db"
        conn = sqlite3.connect(db)
        conn.executescript(
            """
            CREATE TABLE schema_migrations(namespace TEXT, version INTEGER);
            INSERT INTO schema_migrations VALUES ('backtest', 5), ('backtest', 4), ('jobs', 15);
            CREATE TABLE studies(id INTEGER);
            INSERT INTO studies VALUES (1), (2);
            CREATE TABLE tasks(task_id INTEGER);
            INSERT INTO tasks VALUES (1);
            """
        )
        conn.commit()
        conn.close()
        (weekly / "qsuite-2026-W51.db").write_bytes(b"weekly-placeholder")
        before_bytes = db.read_bytes()

        rc, data = run_probe()
        self.assertEqual(rc, 0, data)
        self.assertEqual(data["status"], "ok")
        self.assertEqual(data["integrity_check"], "ok")
        self.assertEqual(data["backup"]["name"], "qsuite-2026-12-20.db")
        self.assertEqual(data["weekly_latest"]["name"], "qsuite-2026-W51.db")
        self.assertEqual(
            data["schema_migrations"],
            {"backtest": {"max_version": 5, "count": 2}, "jobs": {"max_version": 15, "count": 1}},
        )
        self.assertEqual(data["core_table_counts"], {"studies": 2, "tasks": 1})
        self.assertNotIn(str(self.root), json.dumps(data))
        self.assertEqual(db.read_bytes(), before_bytes)

        wal = Path(str(db) + "-wal")
        wal.write_bytes(b"sidecar")
        rc, data = run_probe()
        self.assertNotEqual(rc, 0)
        self.assertEqual(data["reason"], "backup_wal_sidecar_present")
        wal.unlink()

        db.write_bytes(b"not a sqlite database" * 20)
        rc, data = run_probe()
        self.assertNotEqual(rc, 0)
        self.assertEqual(data["reason"], "integrity_check_failed")


if __name__ == "__main__":
    unittest.main()
