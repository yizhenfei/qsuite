"""Temporary files, non-PTY pipes and fake Docker/SSH. Never contact a deployment host."""

from __future__ import annotations

import hashlib
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from scripts import check_deploy_target as guard

SCRIPTS = Path(__file__).resolve().parent
HELPER = SCRIPTS / "maintenance-handoff.py"
spec = importlib.util.spec_from_file_location("handoff", HELPER)
handoff = importlib.util.module_from_spec(spec)
spec.loader.exec_module(handoff)
CID = "b" * 64

# Real Journal + start() and CLI, fake Docker boundary. The stub logs each
# invocation of start independently of the journal so lost receipts are visible.
FRONTEND = """
import importlib.util, sys
from pathlib import Path
spec = importlib.util.spec_from_file_location('control', sys.argv.pop(1))
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)
mode = sys.argv.pop(1)
if mode == 'partial':
    m.WINDOW = 0.25
def current(args, r, **changes):
    if mode == 'replaced' and r['phase'] == 'awaiting_approval':
        raise m.Halt('new generation')
    return {**r['new'], **changes}
def docker(*argv):
    if argv != ('start', 'b' * 64):
        raise AssertionError(argv)
    with open('sent', 'a') as log:
        print(argv[1], file=log)
    if mode == 'lost':
        raise m.Halt('receipt missing')
m.docker = docker
m.current = current
m.inspect = lambda cid: {'started_at': 'boot'}
m.identity = lambda value: value
m.probe_local = lambda r, bind: dict(state='held', armed=True, instance_id='process',
                                    started_at='boot', loaded_sha256=r['temporary']['sha256'])
sys.exit(m.main())
"""


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


class HandoffTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def test_start_is_single_attempt_and_checks_the_exact_prefix(self):
        for mode in ("deny", "partial", "closed", "stale", "replaced", "tamper", "edit-db", "lost", "ok"):
            with self.subTest(mode=mode):
                root = self.root / mode
                root.mkdir()
                record = root / "window.jsonl"
                journal = handoff.Journal(record, True)
                saved = root / "qsuited.toml.normal"
                saved.write_bytes(b"[paths]\nhome_dir='fixture'\n")
                original = handoff.file_stamp(saved)
                (root / "db").mkdir()
                db = root / "db/qsuite.db"
                db.write_bytes(b"state")
                receipt = json.loads(subprocess.check_output([sys.executable, HELPER, "snapshot"], cwd=root))
                seal = dict(receipt, shm_sha256=None, wal_ctime_ns=None)
                cfg = root / "qsuited.toml"
                cfg.write_bytes(b"maintenance = true\n# original " +
                                json.dumps(original, separators=(",", ":")).encode() + b"\n# database " +
                                handoff.canonical(seal) + b"\n" + saved.read_bytes())
                journal.log("armed", original=original, temporary=handoff.file_stamp(cfg),
                            probe={"seal": seal}, database_sha256=receipt["database_sha256"])
                journal.log("created", new=dict(id=CID, state="created", started_at=handoff.NEVER,
                                                finished_at=handoff.NEVER, restart="no", restarts=0, control=True))
                os.close(journal.fd)
                before = record.read_bytes()
                with self.assertRaises(FileExistsError):
                    handoff.Journal(record, True)
                args = [sys.executable, "-c", FRONTEND, str(HELPER), mode, "start",
                        "--record", record.name, "--id", CID, "--record-sha256", sha(before)]
                with subprocess.Popen(args, cwd=root, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                      stderr=subprocess.PIPE) as process:
                    challenge = json.loads(process.stdout.readline())
                    after = record.read_bytes()
                    self.assertEqual(challenge["id"], CID)
                    self.assertEqual(challenge["record_sha256"], sha(after))
                    self.assertEqual(after[:len(before)], before)
                    suffix = after[len(before):]
                    self.assertEqual(suffix.count(b"\n"), 1)
                    self.assertTrue(suffix.endswith(b"\n"))
                    self.assertEqual(json.loads(suffix), dict(journal.record, phase="awaiting_approval",
                                                              nonce=challenge["nonce"]))
                    self.assertFalse((root / "sent").exists())
                    if mode == "tamper":
                        record.write_bytes(after.replace(b"armed", b"drift", 1))
                    if mode == "edit-db":
                        times = db.stat()
                        db.write_bytes(b"other")
                        os.utime(db, ns=(times.st_atime_ns, times.st_mtime_ns))
                    if mode == "stale":
                        challenge["nonce"] = "old"
                    reply = dict(challenge, approved=mode != "deny", authorization="fixture-approval")
                    line = json.dumps(reply).encode() + b"\n"
                    if mode == "partial":
                        process.stdin.write(line[:8])
                        process.stdin.flush()
                        process.wait(timeout=3)
                        out, err = process.communicate()
                    else:
                        out, err = process.communicate(line[:8] if mode == "closed" else line, timeout=3)
                    final = json.loads(out)
                    attempted = mode in {"lost", "ok"}
                    self.assertEqual(process.returncode, 0 if mode == "ok" else 3 if attempted else 2, err)
                    if mode == "ok":
                        self.assertEqual(final["phase"], "held")
                        self.assertEqual(final["instance_id"], "process")
                        self.assertEqual(final["record_sha256"], sha(record.read_bytes()))
                    else:
                        self.assertEqual(final, {"error": "start_unconfirmed" if attempted else "halted",
                                                 "phase": "awaiting_approval"})
                        self.assertTrue(err)
                replay = subprocess.run(args, cwd=root, input=line, capture_output=True, timeout=3)
                self.assertEqual(replay.returncode, 2)
                self.assertEqual((root / "sent").exists(), attempted)
                if attempted:
                    self.assertEqual((root / "sent").read_text().splitlines(), [CID])

    def test_retirement_needs_evidence_and_a_free_original_service(self):
        from argparse import Namespace
        old = dict(id="a" * 64, image_id="sha256:" + "2" * 64, project="old", name="qsuited-retained-a")
        doc = dict(action="retired", old_id=old["id"], old_image_id=old["image_id"],
                   old_project=old["project"], new_id=CID, authorization="archive-1", evidence_sha256="3" * 64)
        cert = self.root / "certificate"
        cert.write_text(json.dumps(doc))
        cert.chmod(0o600)
        args = Namespace(action="drain", retirement=cert, retirement_sha256=sha(cert.read_bytes()))
        record = dict(old=old, new=dict(id=CID))
        with patch.object(handoff, "docker", return_value=b"") as docker:
            handoff.retirement(args, record)
            self.assertEqual(docker.call_count, 3)
            for index in range(3):
                responses = [b""] * 3
                responses[index] = b"another-container"
                docker.side_effect = responses
                with self.assertRaises(handoff.Halt):
                    handoff.retirement(args, record)
            cert.write_text(json.dumps(dict(doc, old_id="wrong")))
            with self.assertRaises(handoff.Halt):
                handoff.retirement(args, record)
            args.retirement_sha256 = sha(cert.read_bytes())
            with self.assertRaises(handoff.Halt):
                handoff.retirement(args, record)

    def test_ordinary_deployment_requires_one_expected_daemon_and_generation(self):
        cfg = self.root / "qsuited.toml"
        cfg.write_text("[paths]\n")
        spec = {"name": "base", "services": {"qsuited": {
                    "container_name": "qsuited", "command": handoff.COMMAND, "restart": "always"}},
                "networks": {"default": {"name": "base_default"}}}
        labels = {"com.docker.compose.project": "base", "com.docker.compose.service": "qsuited"}
        doc = {"Id": CID, "Name": "/qsuited", "Image": "image", "RestartCount": 0,
               "HostConfig": {"NetworkMode": "base_default", "RestartPolicy": {"Name": "always"}},
               "NetworkSettings": {"Networks": {"base_default": {}}}, "State": {"StartedAt": "boot"},
               "Mounts": [{"Source": str(self.root), "Type": "bind", "Destination": "/data/qsuite"}],
               "Config": {"Labels": labels, "Env": [], "Cmd": handoff.COMMAND}}
        retained = ""
        resolved = CID

        def docker(cmd, **kwargs):
            if "inspect" in cmd:
                out = json.dumps([doc])
            elif "config" in cmd:
                out = json.dumps(spec)
            elif "compose" in cmd:
                out = resolved
            elif "retained" in cmd[-1]:
                out = retained
            else:
                out = CID
            return subprocess.CompletedProcess(cmd, 0, stdout=out)

        with patch.object(guard.subprocess, "run", side_effect=docker):
            pin = guard.deployment_pin(self.root)
            self.assertEqual(guard.require_deploy_target(self.root, pin), pin)
            doc["HostConfig"]["RestartPolicy"]["Name"] = "no"
            with self.assertRaises(ValueError):
                guard.deployment_pin(self.root)
            doc["HostConfig"]["RestartPolicy"]["Name"] = "always"
            doc["State"]["StartedAt"] = "other"
            with self.assertRaises(SystemExit):
                guard.require_deploy_target(self.root, pin)
            resolved = "a" * 64
            with self.assertRaises(ValueError):
                guard.deployment_pin(self.root)
            resolved = CID
            labels["com.docker.compose.project"] = "different"
            with self.assertRaises(ValueError):
                guard.deployment_pin(self.root)
            labels["com.docker.compose.project"] = "base"
            retained = "old"
            with self.assertRaises(ValueError):
                guard.deployment_pin(self.root)
            retained = ""
            doc["Config"]["Env"] = ["QSUITE_LOCAL_CONTROL=1"]
            with self.assertRaises(ValueError):
                guard.deployment_pin(self.root)
            doc["Config"]["Env"] = []
            cfg.write_text("maintenance = true\n")
            with self.assertRaises(ValueError):
                guard.deployment_pin(self.root)
            cfg.write_text("[paths]\n")
            (self.root / "qsuited.toml.normal").touch()
            with self.assertRaises(ValueError):
                guard.deployment_pin(self.root)

    def test_force_manual_and_restored_rollback_refuse_before_remote_change(self):
        def fake(name, body):
            path = self.root / name
            path.write_text("#!/usr/bin/env bash\nset -euo pipefail\n" + body)
            path.chmod(0o700)

        fake("git", """
case "$1" in
    fetch|status) ;;
    rev-list|rev-parse) echo "$FIXTURE_SHA" ;;
    *) exit 97 ;;
esac
""")
        fake("docker", '[[ "$1" == "info" ]]')
        fake("scp", 'echo write >> "$FIXTURE_EVENTS"; exit 97')
        fake("ssh", """
source_text=$(cat)
if [[ "$source_text" == *'print(require_deploy_target('* ]]; then
    echo guard >> "$FIXTURE_EVENTS"
    exec python3 - "$FIXTURE_DIR" <<<"$source_text"
elif [[ "$source_text" == *'__LEDGER_START__'* ]]; then
    echo read >> "$FIXTURE_EVENTS"
    echo "$FIXTURE_BASELINE"
else
    echo write >> "$FIXTURE_EVENTS"
    exit 97
fi
""")
        def entry(sha, previous, backup=None):
            return {"action": "deploy", "target_sha": sha, "short_sha": sha[:12],
                    "build_id": sha[:12] + "-linux-x86_64", "prev_sha": previous,
                    "has_migration": bool(backup), "pre_migration_backup": backup, "result": "succeeded"}

        a, b, c = (digit * 64 for digit in "123")
        log = self.root / "calls"
        (self.root / "qsuited.toml.normal").touch()
        backup = f"/data/qsuite/backups/pre-release-{b[:12]}-to-{c[:12]}.db"
        for restore, args in (
            (False, ["--force-redeploy", "--skip-ci-check"]),
            (False, ["--rollback"]),
            (True, ["--rollback", "--after-db-restore", "--rollback-from", c, "--rollback-target", b,
                    "--rollback-build-id", b[:12] + "-linux-x86_64", "--verified-backup", backup]),
        ):
            with self.subTest(args=args):
                log.write_text("")
                latest = entry(c, b, backup if restore else None)
                baseline = "\n".join(["__LEDGER_START__", json.dumps(entry(b, a)), json.dumps(latest),
                                      "__LEDGER_END__", "__LAST_SHA_START__", c[:12], "__LAST_SHA_END__",
                                      "__HEALTH_START__", json.dumps({"status": "ok", "build_id": latest["build_id"]}),
                                      "__HEALTH_END__", "__LEDGER_WRITABLE_START__", "1", "__LEDGER_WRITABLE_END__"])
                env = {"PATH": str(self.root) + os.pathsep + os.environ["PATH"], "FIXTURE_EVENTS": str(log),
                       "FIXTURE_BASELINE": baseline, "FIXTURE_DIR": str(self.root), "FIXTURE_SHA": c}
                result = subprocess.run(["bash", str(SCRIPTS / "deploy-prod.sh"), "--host", "fixture", *args],
                                        text=True, capture_output=True, env=env, timeout=8)
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertIn("PRE_STOP_HALTED", result.stderr)
                self.assertEqual(log.read_text().splitlines(), ["read", "guard"] if "--rollback" in args else ["guard"])


# Model receipts separately from actual effects. The child has one invocation,
# the caller owns the append-only record, and observations cannot send actions.
TRANSITION = """
import importlib.util, json, sys, time, subprocess
from pathlib import Path
spec = importlib.util.spec_from_file_location('control', sys.argv.pop(1))
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)
case = sys.argv.pop(1)
live = Path('live')
record = Path('window')
def state():
    return json.loads(live.read_text())
def change(**effect):
    live.write_text(json.dumps(dict(state(), **effect)))
def events():
    return [json.loads(x)['phase'] for x in record.read_bytes().splitlines()]
def daemon(*args):
    return dict(id='b'*64, project='test', image_id='image', network='net', ports={}, mounts=[],
                control=True, state=state().get('container', 'running'), started_at=state()['boot'],
                restart=state()['policy'])
def current(args, r, **changes):
    m.require(daemon() == dict(r['new'], **changes), 'target changed')
    return daemon()
def status():
    return dict(instance_id=state()['instance'], state=state()['phase'], armed=state()['armed'])
def config(r, armed):
    m.require(armed == state()['armed'], 'config changed')
def probe(r):
    m.require(r['instance_id'] == state()['instance'], 'wrong instance')
    return status()
def local(r, *argv, data=None):
    if argv == ('status',):
        if state().get('io_error'): raise m.Halt('control rejected inconsistent configuration')
        return status()
    if argv[0] == 'status':
        assert argv[1] == '--issue-for'
        ms = -1 if case == 'expired' else 60000
        return dict(status(), proof='private-receipt', proof_expires_at_ms=time.time_ns()//1000000+ms)
    assert json.loads(data)['proof'] == 'private-receipt'
    assert events()[-1] == argv[0] + '_intent' and state()['policy'] == 'no'
    change(sends=state()['sends']+1)
    if argv[0] == 'activate':
        change(phase='active')
        if case == 'lost-activation':
            raise subprocess.TimeoutExpired('docker exec', 30)
        return dict(status(), state='activating')
    assert argv[0] == 'finish'
    change(armed=False)
    if case == 'after-rename':
        change(container='exited')
        raise OSError('process stopped')
    if case == 'eio':
        change(io_error=True)
        raise OSError('directory fsync failed')
    if case == 'lost-finish':
        raise subprocess.TimeoutExpired('docker exec', 30)
    return status()
def docker(*args, **kwargs):
    assert args == ('update', '--restart=always', 'b'*64)
    assert events()[-3:] == ['finish_intent', 'configuration_restored', 'restart_intent']
    assert not state()['armed'] and state()['checks'] >= 2 and state()['policy']=='no'
    if case == 'before-update': raise OSError('disconnected before update')
    change(policy='always')
    if case == 'after-update': raise OSError('disconnected after update')
    if case == 'changed-boot': change(boot='boot2', instance='second')
def health(r):
    if not state()['armed']: change(checks=state()['checks']+1)
m.check_others=lambda *a: None
m.database_matches=lambda *a: None
m.daemon=daemon
m.current=current
m.probe_local=probe
m.config_matches=config
m.local=local
m.docker=docker
m.health=health
sys.exit(m.main())
"""


class InterruptedHandoffTest(unittest.TestCase):
    def test_persist_intent_before_effect_and_keep_restart_disabled_through_restore(self):
        for case, phase, policy in (
            ("expired", "held", "no"),
            ("lost-activation", "activate_intent", "no"),
            ("after-rename", "finish_intent", "no"),
            ("eio", "finish_intent", "no"),
            ("lost-finish", "finish_intent", "no"),
            ("before-update", "restart_intent", "no"),
            ("after-update", "restart_intent", "always"),
            ("changed-boot", "restart_intent", "always"),
            ("ok", "finished", "always"),
        ):
            with self.subTest(case=case), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                record, live = root / "window", root / "live"
                action = "activate" if case in {"expired", "lost-activation"} else "finish"
                initial = "held" if action == "activate" else "active"
                live.write_text(json.dumps(dict(instance="first", boot="boot1", phase=initial, policy="no",
                                                armed=True, sends=0, checks=0)))
                journal = handoff.Journal(record, True)
                journal.log(initial, restart="always", instance_id="first", build_id="fixture", new=dict(
                    id=CID, project="test", image_id="image", network="net", ports={}, mounts=[],
                    control=True, state="running", started_at="boot1", restart="no"))
                pinned = sha(record.read_bytes())
                os.close(journal.fd)

                def run(op, *args):
                    child = subprocess.run([sys.executable, "-c", TRANSITION, str(HELPER), case, op,
                                            "--record", record.name, *args], cwd=root,
                                           capture_output=True, timeout=5)
                    self.assertNotIn(b"private-receipt", child.stdout + child.stderr + record.read_bytes())
                    return child.returncode, json.loads(child.stdout)

                rc, result = run(action, "--instance-id", "first")
                self.assertEqual(rc, 0 if case == "ok" else 2 if case == "expired" else 3)
                self.assertEqual(result["phase"], phase)
                observed = json.loads(live.read_bytes())
                self.assertEqual(observed["policy"], policy)
                self.assertEqual(observed["sends"], int(case != "expired"))
                if rc != 3:
                    continue
                self.assertTrue(result["error"].endswith("_unconfirmed"))
                before = record.read_bytes()
                self.assertEqual(run(action, "--instance-id", "first"), (rc, result))
                self.assertEqual(run("verify"), (rc, result))
                self.assertEqual(json.loads(live.read_bytes()), observed)
                self.assertEqual(run("inspect", "--id", "c"*64, "--record-sha256", pinned)[0], 2)
                with record.open("ab") as out:
                    out.write(b'{"torn":')
                rc, view = run("inspect", "--id", CID, "--record-sha256", pinned)
                self.assertEqual(rc, 0)
                self.assertTrue(view["observation_only"])
                self.assertFalse(view["complete"])
                self.assertEqual(view["observed_container"]["restart"], policy)
                self.assertEqual(view["observed_container"]["state"], observed.get("container", "running"))
                if case in {"after-rename", "eio"}:
                    self.assertIsNone(view["observed_status"])
                else:
                    self.assertEqual(view["observed_status"]["instance_id"], observed["instance"])
                    self.assertEqual(view["observed_status"]["state"], "active")
                self.assertEqual(view["observed_config"], "temporary" if observed["armed"] else "original")
                self.assertEqual(record.read_bytes(), before + b'{"torn":')

    def test_snapshot_refuses_an_active_owner_or_a_partial_pair(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "db").mkdir()
            path = root / "db/qsuite.db"
            path.write_bytes(b"database")
            cmd = [sys.executable, HELPER, "snapshot"]

            def snap():
                return subprocess.run(cmd, cwd=root, capture_output=True, timeout=5)

            with (root / "qsuited.lock").open("w") as holder:
                handoff.fcntl.flock(holder, handoff.fcntl.LOCK_EX)
                self.assertEqual(snap().returncode, 2)
            doc = json.loads(snap().stdout)
            self.assertEqual(sha(handoff.canonical(doc["database"])), doc["database_sha256"])
            self.assertIsNone(doc["database"]["files"]["wal"])
            wal = path.with_suffix(".db-wal")
            wal.write_bytes(b"wal")
            self.assertEqual(snap().returncode, 2)
            shm = path.with_suffix(".db-shm")
            shm.write_bytes(b"index")
            pinned = json.loads(snap().stdout)
            self.assertEqual(pinned["database"]["wal_sha256"], sha(b"wal"))
            self.assertNotEqual(pinned["database_sha256"], doc["database_sha256"])
            os.link(wal, root / "copy")
            self.assertEqual(snap().returncode, 2)
