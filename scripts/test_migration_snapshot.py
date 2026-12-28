"""Run the production entry points with local SSH parsing and no Docker or network."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from scripts import migration_snapshot as snapshot

ROOT = Path(__file__).resolve().parent.parent
B, C = "b" * 64, "c" * 64
NAME = f"pre-release-{B[:12]}-to-{C[:12]}.db"

# SSH joins arguments with spaces. Execute the original stdin in a remote shell.
SSH = """#!/bin/bash
[[ "$1" == -T ]] && shift
while [[ "$1" == -o ]]; do shift 2; done
[[ "$1" == isolated ]] || exit 99
shift
if [[ "$*" == "python3 - create "* && "$FAULT" == no_remote ]]; then cat >/dev/null; exit 0; fi
if [[ "$*" == "python3 - create "* && "$FAULT" == swapped ]]; then
    /bin/bash -c "$*" || exit $?
    cp "$D/wrong.db" "$D/backups/migration-$8.db" || exit 1
    exit 0
fi
exec /bin/bash -c "$*"
"""
GATE = r"""
import hashlib, json, os, sqlite3, sys
from pathlib import Path
root = Path(os.environ["D"])
data = json.load(sys.stdin)
nonce, stage = data.pop("nonce"), data.pop("stage")
action, op, instance = data.pop("action"), data.pop("operation_id"), data.pop("instance")
expected = data.pop("snapshot_id")
assert hashlib.sha256(json.dumps(data,sort_keys=True,separators=(",",":")).encode()).hexdigest() == expected
with (root / "calls").open("a") as f:
    print(action, stage, file=f)
fault = os.environ["FAULT"]
phase = os.environ.get("QSUITE_MIGRATION_START_PHASE")
checked = os.environ.get("QSUITE_MIGRATION_PULL_RECEIPT")
if stage == "before_start":
    assert phase in ("pre_switch", "pre_up")
    target = data["prev_sha" if action == "rollback" else "target_sha"]
    stamp = root / "first-start"
    if phase == "pre_switch":
        assert checked is None
        stamp.write_text(json.dumps([op, action, expected, nonce]))
    else:
        first_op, first_action, first_snapshot, first = json.loads(stamp.read_bytes())
        assert [op, action, expected] == [first_op, first_action, first_snapshot]
        assert checked == f"QSUITE_CHECKED:{first}:{target}" and nonce != first
        stamp.unlink()
        if fault == "reuse":
            nonce = first
    with (root / "calls").open("a") as f:
        print(action, phase, file=f)
    if fault == phase:
        sys.exit(8)
else:
    assert phase is None and checked is None
if fault == "telemetry" and stage == "before_stop":
    db = sqlite3.connect(root / "db/qsuite.db")
    db.execute("INSERT INTO worker_metrics VALUES(1)")
    db.commit()
if fault == stage:
    print("MUST_NOT_LOG",file=sys.stderr)
    sys.exit(7)
if fault == "replay":
    nonce = "stale"
if fault == "extra":
    print("MUST_NOT_LOG")
print(stage, nonce)
"""

GIT = """#!/bin/bash
case "$1" in
  status|fetch|log) ;;
  rev-list) echo "$C" ;;
  rev-parse)
    sha="$C"
    [[ "$*" == *"$B"* ]] && sha="$B"
    if [[ "$2" == --short=12 ]]; then echo "${sha:0:12}"; else echo "$sha"; fi ;;
  diff)
    if [[ "$3" == "$C..$C" ]]; then exit 0; fi
    if [[ "$FAULT" == normal ]]; then echo README.md; else echo crates/qsuite-storage/src/tasks/migration.rs; fi ;;
  show)
    [[ "$2" == "$B":crates/* || "$2" == "$C":crates/* ]] || exit 5
    printf 'pub const OLD_MIGRATIONS: &[Migration] = &[\nMigration {version: 1, sql: "first",},\n];\n' ;;
  *) exit 88 ;;
esac
"""
DOCKER = r"""#!/bin/bash
set -eu
echo "$*" >> "$D/calls"
case "$*" in
  'exec qsuite-registry'*) echo 0 ;;
  load) cat >/dev/null ;;
  'compose -f docker-compose.yml config --format json')
    echo '{"services":{"qsuited":{"command":["qsuited","--config","/data/qsuite/qsuited.toml"],"volumes":[{"source":"'"$D"'","target":"/data/qsuite","type":"bind"}]}}}' ;;
  'inspect --format ['*'.RestartCount'*)
    state='"Running":true,"Status":"running","Pid":1,"ExitCode":0'
    if [[ -f "$D/stopped" ]]; then
        state='"Running":false,"Status":"exited","Pid":0,"ExitCode":0'
        [[ "$FAULT" != exit137 ]] || state='"Running":false,"Status":"exited","Pid":0,"ExitCode":137'
    fi
    cid="$C"; img="$B"
    [[ ! -f "$D/up" ]] || img="$C"
    if [[ -f "$D/stopped" && "$FAULT" == replaced ]]; then cid="$B"; fi
    echo '["'"$cid"'","sha256:'"$img"'",{"StartedAt":"started","OOMKilled":false,"Restarting":false,"Paused":false,"Dead":false,"Error":"",'"$state"'},0]' ;;
  'inspect --format ['*)
    running=true
    [[ "$FAULT" == stopped ]] && running=false
    img="$B"
    [[ ! -f "$D/up" ]] || img="$C"
    echo '["'"$C"'","sha256:'"$img"'",'"$running"',"started",["qsuited","--config","/data/qsuite/qsuited.toml"],[{"Type":"bind","RW":true,"Source":"'"$D"'","Destination":"/data/qsuite"}]]'
    if [[ "$FAULT" == inspect ]]; then exit 42; fi ;;
  "exec $C python3 -c "*)
    if [[ "$FAULT" == wrong_db ]]; then exit 101; fi
    echo open ;;
  "exec $C qsuited storage backup --config /data/qsuite/qsuited.toml --dest /data/qsuite/backups/migration-"*.db)
    [[ "$9" =~ ^/data/qsuite/backups/migration-[0-9a-f]{32}.db$ ]] || exit 100
    f="$D/backups/${9##*/}"
    case "$FAULT" in
      skipped) exit 0 ;;
      missing) ;;
      empty) touch "$f" ;;
      corrupt) echo invalid > "$f" ;;
      stale) cp "$D/db/qsuite.db" "$f"; touch -t 201001010000 "$f" ;;
      wrong_version) cp "$D/wrong.db" "$f" ;;
      *) cp "$D/db/qsuite.db" "$f" ;;
    esac
    if [[ -f "$f" ]]; then chmod 600 "$f"; fi
    echo "Backup: $9"
    if [[ "$FAULT" == failed ]]; then exit 77; fi ;;
  "run --rm -v $D/backups:/backups:ro --entrypoint python3 "*)
    [[ "${10}" == /backups ]] || exit 91
    exec "$PY" -c "$9" "$D/backups" "${@:11}" ;;
  "run --rm -i -v $D:/data/qsuite -v $D:/evidence:ro --entrypoint python3 "*)
    shift
    [[ "${12}" == /data/qsuite && "${22}" == /evidence ]] || exit 92
    "$PY" -c "${11}" "$D" "${@:13:9}" "$D" "${23}"
    if [[ "$FAULT" == bad_restore ]]; then cp "$D/wrong.db" "$D/db/qsuite.db"; fi ;;
  "run --rm --network none --read-only -v $D:/data/qsuite:ro --entrypoint python3 "*)
    "$PY" -c "${12}" "${13/\/data\/qsuite/$D}" "${14/\/data\/qsuite/$D}" "${15}" "${16}" "${17}" ;;
  'run --rm --network none --read-only '*"storage backup --config /data/qsuite/qsuited.toml --dest /data/qsuite/backups/$NAME")
    [[ -f "$D/stopped" && "$*" == *"$D/db/qsuite.db:/data/qsuite/db/qsuite.db:ro"* ]] || exit 102
    case "$FAULT" in
        final_skipped) exit 0 ;;
        final_missing) ;;
        final_failed) exit 46 ;;
        final_swap) cp "$D/wrong.db" "$D/backups/$NAME" ;;
        final_stale) cp "$D/db/qsuite.db" "$D/backups/$NAME"; touch -t 201001010000 "$D/backups/$NAME" ;;
        final_old) cp "$D"/backups/migration-*.db "$D/backups/$NAME" ;;
        *) cp "$D/db/qsuite.db" "$D/backups/$NAME" ;;
    esac
    if [[ -f "$D/backups/$NAME" ]]; then chmod 600 "$D/backups/$NAME"; fi
    echo "Backup: /data/qsuite/backups/$NAME" ;;
  'run --rm --network none --read-only '*)
    [[ "$*" == *"--entrypoint qsuited sha256:$B storage check --config /data/qsuite/qsuited.toml" ]] || exit 89
    [[ "$FAULT" != check ]] || exit 3
    if [[ "$FAULT" == lost_reply ]]; then exit 0; fi
    if [[ "$FAULT" == config ]]; then echo '# changed' >> "$D/qsuited.toml"; fi
    if [[ "$FAULT" == market ]]; then echo bad > "$D/market/manifest.json"; fi
    echo "Model blobs: ok (0 verified)"
    echo "Fingerprint blobs: ok (0 verified)"
    echo "Backtest archive blobs: ok (0 verified)"
    echo "Database integrity and foreign keys: ok"
    checked="$D/db/qsuite.db"
    for arg in "$@"; do
        if [[ "$arg" == *:/data/qsuite/db:ro ]]; then
            link="$(readlink "${arg%%:*}/qsuite.db")"
            checked="$D/backups/${link##*/}"
        fi
    done
    echo "Database size: $(stat -c%s "$checked") bytes"
    echo 'Market snapshot: ok (2024-06-18)' ;;
  'image inspect --format '*)
    if [[ "$*" == *":${B:0:12}" ]]; then echo "sha256:$B"; else echo "sha256:$C"; fi ;;
  *'pull qsuited')
    if [[ "$FAULT" == late_config ]]; then echo '# changed' >> "$D/qsuited.toml"; fi
    if [[ "$FAULT" == late_swap ]]; then cp "$D/wrong.db" "$D/db/qsuite.db"; fi ;;
  *'stop qsuited')
    if [[ "$FAULT" == late_task || "$FAULT" == final_old ]]; then "$PY" -c "import os,sqlite3; d=sqlite3.connect(os.environ['D']+'/db/qsuite.db'); d.execute('update task_stats set tokens=8');d.commit()"; fi
    touch "$D/stopped" ;;
  *'up -d qsuited')
    if [[ -f "$D/stopped" && -f "$D/up" ]]; then rm -f "$D/up" "$D/stopped"; exit 0; fi
    rm -f "$D/stopped"
    if [[ "$FAULT" == up ]]; then exit 47; fi
    touch "$D/up" ;;
  'inspect --format {{.State.Running}} {{.RestartCount}} {{.State.Status}} qsuited') echo 'true 0 running' ;;
  'inspect --format {{.State.Running}} qsuited') echo true ;;
  'inspect --format {{.RestartCount}} qsuited') echo 0 ;;
  'inspect --format {{.Image}} qsuited')
    if [[ ! -f "$D/up" ]]; then echo "sha256:$B"; else echo "sha256:$C"; fi ;;
  'inspect --format {{.State.Running}} {{.RestartCount}} qsuited') echo 'true 0' ;;
  'inspect '*|'exec '*|'run '*) exit 90 ;;
esac
"""
CURL = """#!/bin/bash
sha="$B"
[[ -f "$D/up" ]] && sha="$C"
echo '{"status":"ok","build_id":"'"${sha:0:12}"'-linux-x86_64"}'
"""
# Registry Python snippets have no bearing on the release gates. Do not let
# them open a socket, even if a real local registry is available.
PYTHON = """#!/bin/bash
if [[ "$1" == - && ( "$2" == qsuite* || "$2" == "${C:0:12}" && "$3" == "$C" ) ]]; then
  cat >/dev/null
  exit 0
fi
exec "$PY" "$@"
"""


# The rollback host scripts use urllib for their loopback probes.
PROBES = """
import io, json, os, socket, urllib.request
def denied(*args):
    raise AssertionError('unexpected network')
socket.socket.connect = denied
class Local:
    def open(self, req, **kwargs):
        if req.full_url.endswith('/api/health'):
            return io.BytesIO(json.dumps(dict(build_id=os.environ['C'][:12]+'-linux-x86_64')).encode())
        if '/manifests/' in req.full_url:
            layer = dict(size=1, digest='layer')
            return io.BytesIO(json.dumps(dict(config=layer, layers=[layer])).encode())
        if '/blobs/' in req.full_url:
            response = io.BytesIO(b'x')
            response.headers = {'Content-Length':'1'}
            return response
        raise AssertionError(req.full_url)
urllib.request.build_opener = lambda *args: Local()
"""


def deployment(sha, prev=None, **kwargs):
    return dict(action="deploy", target_sha=sha, short_sha=sha[:12], prev_sha=prev,
                build_id=sha[:12] + "-linux-x86_64", has_migration=bool(prev),
                result="succeeded") | kwargs


def market_file(root, name="trading_calendar"):
    data = name.encode()
    path = root / f"data/{name}.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    return dict(path=str(path.relative_to(root)), byte_size=len(data), row_count=1,
                sha256=hashlib.sha256(data).hexdigest())


def stock_manifest(root, *, calendar_only=False):
    tables = {"trading_calendar": market_file(root)}
    if not calendar_only:
        tables["security_info"] = market_file(root, "security_info")
        tables["daily_bar"] = dict(row_count=1, partitions=[dict(market_file(root, "bars"), year=2024)])
    return dict(schema_version=1, generated_at="2024-06-18T00:00:00Z", calendar_start_date="1990-12-19",
                latest_trade_date="2024-06-18", tables=tables)


def seed(root):
    for name in ("db", "backups", "market", "bin"):
        (root / name).mkdir()
    (root / "docker-compose.yml").write_text("services: {}")
    (root / "qsuited.toml").write_text('[paths]\nhome_dir="/data/qsuite"\n')
    (root / "market/manifest.json").write_text(json.dumps(stock_manifest(root / "market")))
    (root / ".last_deployed_sha").write_text(B[:12] + "\n")
    (root / "release-history.jsonl").write_text(json.dumps(deployment(B)) + "\n")
    (root / "qsuited.lock").touch()
    (root / "backups/.backup.lock").touch()
    db = sqlite3.connect(root / "db/qsuite.db")
    db.executescript("""
        CREATE TABLE schema_migrations(namespace, version, name, checksum_sha256, applied_at);
        CREATE TABLE factors(id);
        INSERT INTO factors VALUES(1);
        CREATE TABLE tasks(task_id, status, kind);
        CREATE TABLE task_stats(task_id, tokens);
        CREATE TABLE worker_metrics(n);
        INSERT INTO task_stats VALUES(1,0);
        CREATE TABLE task_checkpoints(task_id, snapshot_ref, cursor_json);
        CREATE TABLE factor_eval_tasks(request_json, result_summary_json);
    """)
    db.executemany("INSERT INTO schema_migrations VALUES(?,1,'first',?,'t')",
                   [(name, hashlib.sha256(b"first").hexdigest()) for name in snapshot.MIGRATIONS])
    db.commit()
    wrong = sqlite3.connect(root / "wrong.db")
    db.backup(wrong)
    wrong.execute("UPDATE schema_migrations SET version=2 WHERE namespace='jobs'")
    wrong.commit()
    wrong.close()
    db.close()


class DeployTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = root = Path(tmp.name).resolve()
        seed(root)
        self.dest = root / "backups" / NAME
        self.old = root / "backups/pre-release-a-to-b.db"
        self.old.write_bytes(b"previous")
        gh = """#!/bin/bash
echo '[{"headSha":"'"$C"'","event":"push","status":"completed","conclusion":"success","databaseId":1}]'
"""
        for cmd, body in dict(git=GIT, gh=gh, ssh=SSH, docker=DOCKER, curl=CURL, python3=PYTHON,
                              scp="#!/bin/bash\nexit 0\n").items():
            path = root / "bin" / cmd
            path.write_text(body)
            path.chmod(0o700)
        gate = root / "gate"
        gate.write_text("#!" + sys.executable + "\n" + GATE)
        gate.chmod(0o700)
        self.env = dict(QSUITE_MIGRATION_GATE=str(gate), PATH=f"{root}/bin:/usr/bin:/bin", PY=sys.executable, D=str(root),
                        B=B, C=C, NAME=NAME, DEPLOY_PRE_RELEASE_BACKUP_KEEP="2")
        self.ledger = root / "release-history.jsonl"

    def run_deploy(self, fault, *extra):
        (self.root / "calls").write_text("")
        proc = subprocess.run(
            ["bash", str(ROOT / "scripts/deploy-prod.sh"), "--host", "isolated", "--full-image",
             "--compose-dir", str(self.root), "--skip-local-cli", "--health-timeout", "1", *extra],
            env=self.env | {"FAULT": fault}, capture_output=True, text=True, timeout=20)
        calls = (self.root / "calls").read_text()
        self.assertNotIn("MUST_NOT_LOG", proc.stdout + proc.stderr)
        return proc, calls

    def deploy(self, fault, *extra, success=False):
        proc, calls = self.run_deploy(fault, *extra)
        self.assertEqual(proc.returncode, 0 if success else 1, proc.stdout + proc.stderr + calls)
        stage = json.loads((self.root / "current_release.json").read_text())["stage"]
        self.assertEqual(stage, "succeeded" if success else "halted")
        if not success and fault != "up":
            for needle in ("/qsuite:latest", "/qsuite-worker:latest", "pull qsuited", "up -d qsuited", "prune"):
                self.assertNotIn(needle, calls)
            self.assertFalse((self.root / "up").exists())
        self.assertEqual(self.old.read_bytes(), b"previous")
        return calls

    def run_rollback(self, fault, probes=PROBES):
        (self.root / "calls").write_text("")
        (self.root / "bin/sitecustomize.py").write_text(probes)
        proc = subprocess.run(
            [sys.executable, str(ROOT / "ops/release-agent/rollback.py"), "--json",
             "--host", "isolated", "--compose-dir", str(self.root), "--prev-short", B[:12],
             "--prev-sha", B, "--target-short", C[:12], "--target-sha", C, "--health-timeout", "1",
             "--release-id", "isolated-rb", "--has-migration"],
            capture_output=True, text=True, timeout=20,
            env=self.env | {"PYTHONPATH": str(self.root / "bin"), "FAULT": fault})
        calls = (self.root / "calls").read_text()
        return proc, calls

    def rollback(self, fault="", rc=0):
        proc, calls = self.run_rollback(fault, PROBES)
        self.assertEqual(proc.returncode, rc, proc.stdout + proc.stderr + calls[-1200:])
        result = json.loads(proc.stdout)
        for private in ("MUST_NOT_LOG", "stopped_files", "snapshot_context", "orig_uid", "stdout_tail"):
            self.assertNotIn(private, proc.stdout + proc.stderr)
        self.assertEqual(result["status"], {0: "rolled_back", 1: "failed", 2: "halted"}[rc])
        if rc:
            self.assertNotIn("up -d qsuited", calls)
            self.assertEqual("stop qsuited" in calls, rc == 1)
        else:
            self.assertLess(calls.index("stop qsuited"), calls.index("up -d qsuited"))
        return result

    def select_rollback(self, rc):
        proc = subprocess.run(
            [sys.executable, str(ROOT / "scripts/deploy_prod_helper.py"), "select-rollback",
             "--after-db-restore", "1"], input=self.ledger.read_text(), text=True, capture_output=True)
        self.assertEqual(proc.returncode, rc, proc.stdout + proc.stderr)
        return proc

    def test_provable_early_failure_then_success(self):
        self.deploy("stopped")
        before = self.ledger.read_bytes()
        self.deploy("ok", success=True)
        self.assertTrue(self.ledger.read_bytes().startswith(before))
        self.select_rollback(0)
        self.assertEqual(self.rollback()["rollback_mode"], "ledger_rollback_from_target")
        self.assertTrue(self.ledger.read_bytes().startswith(before))

    def test_ambiguous_attempts_remain_blocked(self):
        self.deploy("stopped")
        self.deploy("ok", success=True)
        baseline, early, *rest = map(json.loads, self.ledger.read_text().splitlines())
        self.assertIsNone(early["pre_migration_backup"])
        late = rest[-1]
        no_phase = deployment(C, B, result="failed", pre_migration_backup=None)
        for name, records in [
            ("failure after success", [*rest, early]),
            ("no phase", [no_phase, *rest]),
            ("order unknown", [early, early, *rest]),
            ("flag changed", [dict(early, has_migration=False), *rest]),
            ("previous path", [dict(early, pre_migration_backup=str(self.old)), *rest]),
            ("different attempt", [*rest, dict(late, pre_migration_backup=str(self.old))]),
        ]:
            with self.subTest(name=name):
                raw = "".join(json.dumps(row) + "\n" for row in (baseline, *records))
                self.ledger.write_text(raw)
                self.select_rollback(4)
                self.rollback("ambiguous", rc=2)
                self.assertEqual(self.ledger.read_text(), raw)

    def test_previous_file_or_unrecorded_success_cannot_stand_in_for_this_attempt(self):
        self.dest.write_bytes((self.root / "db/qsuite.db").read_bytes())
        prior = self.dest.read_bytes()
        self.deploy("existing")
        (self.root / "up").touch()
        self.rollback(rc=2)
        self.ledger.write_text(json.dumps(deployment(B)) + "\n")
        self.rollback(rc=2)
        self.assertEqual(self.dest.read_bytes(), prior)

    def test_missing_final_entry_after_cutover(self):
        self.deploy("ok", success=True)
        self.ledger.write_text("".join(self.ledger.read_text().splitlines(keepends=True)[:-1]))
        self.assertEqual(self.rollback()["rollback_mode"], "direct_restore_to_baseline")

    def test_snapshot_is_independent_and_mandatory(self):
        self.deploy("ok", success=True)
        baseline, receipt, record = map(json.loads, self.ledger.read_text().splitlines())
        self.assertEqual(set(receipt), {"migration_snapshot"})
        doc = receipt["migration_snapshot"]
        self.assertEqual(doc["sha256"], snapshot.digest(self.dest))
        self.assertEqual(doc["sha256"], record["snapshot_sha256"])
        self.assertEqual(doc["attempt"], record["snapshot_attempt"])
        legacy = deployment(C, B, pre_migration_backup=str(self.dest))
        for name, rows in [
            ("missing", [legacy]),
            ("duplicate", [receipt, receipt, record]),
            ("wrong digest", [{"migration_snapshot": doc | {"sha256": "0" * 64}}, record]),
            ("two receipts", [receipt, {"migration_snapshot": doc | {"attempt": "1"*32}}, record]),
            ("swapped release", [{"migration_snapshot": doc | {"prev_sha": "a"*64}}, record]),
            ("after result", [record, receipt]),
            ("missing attempt", [receipt, legacy]),
        ]:
            with self.subTest(name=name):
                raw = "".join(json.dumps(row)+"\n" for row in (baseline, *rows))
                self.ledger.write_text(raw)
                self.rollback(rc=2)
                self.assertEqual(self.ledger.read_text(), raw)

    def test_unrecorded_target_cannot_select_a(self):
        baseline = deployment(B, "a" * 64)
        self.ledger.write_text(json.dumps(baseline)+"\n")
        self.deploy("up")
        self.select_rollback(4)
        self.ledger.write_text("".join(self.ledger.read_text().splitlines(keepends=True)[:-1]))
        self.select_rollback(4)

    def test_recheck_after_stop_preserves_real_changes(self):
        self.deploy("ok", success=True)
        original = self.ledger.read_bytes()
        for fault in ("before_stop", "before_restore", "exit137", "replaced", "late_task"):
            with self.subTest(fault=fault):
                (self.root / "stopped").unlink(missing_ok=True)
                got = self.rollback(fault, rc=2 if fault == "before_stop" else 1)
                self.assertNotIn("MUST_NOT_LOG", json.dumps(got))
                self.assertEqual(self.ledger.read_bytes(), original)
                self.assertFalse((self.root / "backups/rolled-back-isolated-rb").exists())
        with sqlite3.connect(self.root / "db/qsuite.db") as db:
            self.assertEqual(db.execute("SELECT tokens FROM task_stats").fetchone(), (8,))

    def test_after_restore_denial(self):
        self.check_late_change("before_start", False)

    def test_after_restore_denial_direct(self):
        self.check_late_change("before_start", True)

    def test_missing_gate(self):
        self.env.pop("QSUITE_MIGRATION_GATE")
        self.assertNotIn("stop qsuited", self.deploy("ok"))

    def test_manual_rollback_guard(self):
        self.deploy("ok", success=True)
        original = self.ledger.read_bytes()
        self.rollback("before_start", rc=1)
        for fault in ("late_config", "ok"):
            with self.subTest(fault=fault):
                (self.root / "calls").write_text("")
                self.ledger.write_bytes(original)
                (self.root / "qsuited.toml").write_text('[paths]\nhome_dir="/data/qsuite"\n')
                proc = subprocess.run(
                    ["bash", str(ROOT / "scripts/deploy-prod.sh"), "--host", "isolated",
                     "--compose-dir", str(self.root), "--rollback", "--after-db-restore", "--release-id", "isolated-rb",
                     "--health-timeout", "1"],
                    env=self.env | {"PYTHONPATH": str(self.root / "bin"), "FAULT": fault},
                    capture_output=True, text=True, timeout=20)
                calls = (self.root / "calls").read_text()
                self.assertEqual(proc.returncode, 0 if fault == "ok" else 1, proc.stdout + proc.stderr)
                self.assertEqual("up -d qsuited" in calls, fault == "ok")

    def assert_protected_delta(self, direct):
        self.deploy("up" if direct else "ok", success=not direct)
        (self.root / "up").touch()
        db = self.root / "db/qsuite.db"
        before = db.read_bytes()
        ledger = self.ledger.read_bytes()
        saved = self.dest.read_bytes()
        for sql, reason in [
            ("INSERT INTO tasks VALUES(22,'queued','combine')", "tasks"),
            ("UPDATE task_stats SET tokens=12 WHERE task_id=1", "task_stats"),
            ("UPDATE schema_migrations SET version=27 WHERE namespace='jobs'", "migration history"),
        ]:
            with self.subTest(reason=reason):
                for sidecar in ("-wal", "-shm"):
                    Path(str(db) + sidecar).unlink(missing_ok=True)
                db.write_bytes(before)
                subprocess.run([sys.executable, "-c", """
import os, sqlite3, sys
db = sqlite3.connect(sys.argv[1])
db.execute("PRAGMA journal_mode=WAL")
db.execute("PRAGMA wal_autocheckpoint=0")
db.execute(sys.argv[2])
db.commit()
os._exit(0)
""", str(db), sql], check=True)
                # Simulate Step 5's additional read-only bind for SQLite SHM.
                Path(str(db) + "-shm").chmod(0o400)
                state = {f: f.read_bytes() for f in db.parent.iterdir()}
                self.assertEqual(len(state), 3)
                result = self.rollback(rc=2)
                self.assertIn(reason, result["reason"])
                self.assertEqual(state, {f: f.read_bytes() for f in db.parent.iterdir()})
                self.assertEqual(saved, self.dest.read_bytes())
                self.assertEqual(ledger, self.ledger.read_bytes())
                self.assertFalse((self.root / "backups/rolled-back-isolated-rb").exists())

    def test_wal_changes_ledger(self):
        self.assert_protected_delta(False)

    def test_wal_changes_direct(self):
        self.assert_protected_delta(True)

    def test_ledger_rollback(self):
        self.deploy("ok", success=True)
        self.assertEqual(self.rollback()["rollback_mode"], "ledger_rollback_from_target")

    def test_direct_rollback(self):
        self.deploy("up")
        (self.root / "up").touch()
        self.assertEqual(self.rollback()["rollback_mode"], "direct_restore_to_baseline")

    def check_rollback_failures(self, direct):
        if direct:
            self.deploy("up")
            (self.root / "up").touch()
        else:
            self.deploy("ok", success=True)
        original = self.dest.read_bytes()
        ledger = self.ledger.read_bytes()
        manifest = self.root / "market/manifest.json"
        manifest.unlink()
        self.rollback("dependency", rc=2)
        manifest.write_text(json.dumps(stock_manifest(self.root / "market")))
        self.assertEqual(self.ledger.read_bytes(), ledger)
        self.assertEqual(self.dest.read_bytes(), original)
        self.dest.unlink()
        self.assertEqual(len(list(self.dest.parent.glob("migration-*.db"))), 1)
        self.rollback("missing_final", rc=2)
        self.dest.write_bytes(original)
        db = sqlite3.connect(self.dest)
        db.execute("UPDATE factors SET id=55")
        db.commit()
        self.assertEqual(db.execute("PRAGMA quick_check").fetchall(), [("ok",)])
        db.close()
        self.rollback("swap", rc=2)
        self.assertEqual(self.ledger.read_bytes(), ledger)

    def test_pre_stop_ledger(self):
        self.check_rollback_failures(False)

    def test_pre_stop_direct(self):
        self.check_rollback_failures(True)

    def check_late_change(self, fault, direct):
        if direct:
            self.deploy("up")
            (self.root / "up").touch()
        else:
            self.deploy("ok", success=True)
        before = self.dest.read_bytes()
        db = self.root / "db/qsuite.db"
        original = db.read_bytes()
        result = self.rollback(fault, rc=1)
        self.assertTrue(result["error"])
        self.assertEqual(self.dest.read_bytes(), before)
        evidence = self.root / "backups/rolled-back-isolated-rb/qsuite.db"
        self.assertEqual(evidence.read_bytes(), original)
        for line in self.ledger.read_text().splitlines():
            row = json.loads(line)
            self.assertFalse(row.get("action") == "rollback" and row.get("result") == "succeeded")

    def test_restore_reply_cannot_hide_wrong_db_ledger(self):
        self.check_late_change("bad_restore", False)

    def test_restore_reply_cannot_hide_wrong_db_direct(self):
        self.check_late_change("bad_restore", True)

    def test_ledger_entrypoint_rechecks_before_up(self):
        self.check_late_change("late_config", False)

    def test_direct_entrypoint_rechecks_before_up(self):
        self.check_late_change("late_swap", True)

    def test_failed_backup_never_switches_or_claims_a_path(self):
        for case in ("stopped", "inspect", "no_remote", "failed", "skipped", "missing", "empty",
                     "corrupt", "stale", "wrong_version", "check", "existing", "wrong_db",
                     "swapped", "lost_reply", "config", "market"):
            with self.subTest(case=case):
                self.ledger.write_text(json.dumps(deployment(B)) + "\n")
                (self.root / "market/manifest.json").write_text(json.dumps(stock_manifest(self.root / "market")))
                self.dest.unlink(missing_ok=True)
                if case == "existing":
                    self.dest.write_bytes(b"do not replace")
                calls = self.deploy(case)
                rows = [json.loads(line) for line in self.ledger.read_text().splitlines()]
                self.assertEqual(rows[-1]["result"], "failed")
                self.assertIsNone(rows[-1]["pre_migration_backup"])
                self.assertEqual([r["target_sha"] for r in rows if r.get("result") == "succeeded"], [B])
                self.assertEqual((self.root / ".last_deployed_sha").read_text().strip(), B[:12])
                if case in ("stopped", "inspect", "existing"):
                    self.assertNotIn("storage backup", calls)
                if case == "existing":
                    self.assertEqual(self.dest.read_bytes(), b"do not replace")

    def test_stop_boundaries(self):
        for fault in ("before_stop", "replay", "extra", "after_stop", "exit137", "replaced"):
            with self.subTest(fault=fault):
                self.dest.unlink(missing_ok=True)
                (self.root / "stopped").unlink(missing_ok=True)
                self.ledger.write_text(json.dumps(deployment(B)) + "\n")
                calls = self.deploy(fault)
                self.assertEqual("stop qsuited" in calls, fault in ("after_stop", "exit137", "replaced"))
                self.assertEqual((self.root / "stopped").exists(), "stop qsuited" in calls)
                self.assertNotIn("migration_snapshot", self.ledger.read_text())

    def test_final_point_required(self):
        for fault in ("final_missing", "final_swap", "final_stale", "final_failed", "final_skipped", "before_start"):
            with self.subTest(fault=fault):
                self.dest.unlink(missing_ok=True)
                (self.root / "stopped").unlink(missing_ok=True)
                self.ledger.write_text(json.dumps(deployment(B)) + "\n")
                calls = self.deploy(fault)
                self.assertIn("stop qsuited", calls)
                self.assertTrue((self.root / "stopped").exists())
                self.assertNotIn("migration_snapshot", self.ledger.read_text())
                self.assertIsNone(json.loads(self.ledger.read_text().splitlines()[-1])["pre_migration_backup"])

    def test_old_preparation_not_accepted_as_final(self):
        self.deploy("final_old")
        self.assertNotIn("migration_snapshot", self.ledger.read_text())
        self.assertTrue((self.root / "stopped").exists())

    def test_shutdown_commit_included_and_restored(self):
        calls = self.deploy("late_task", success=True)
        self.assertLess(calls.index("deploy before_stop"), calls.index("stop qsuited"))
        self.assertLess(calls.index("stop qsuited"), calls.index("deploy after_stop"))
        self.assertLess(calls.index("deploy after_stop"), calls.rindex("storage backup"))
        self.assertLess(calls.index("deploy before_start"), calls.index("/qsuite:latest"))
        doc = json.loads(self.ledger.read_text().splitlines()[-2])["migration_snapshot"]
        self.assertEqual(doc["role"], "final")
        self.assertEqual(doc["preparation"]["role"], "preparation")
        self.assertNotEqual(doc["sha256"], doc["preparation_sha256"])
        self.assertEqual(doc["preparation_id"], snapshot.snapshot_id(doc["preparation"]))
        self.rollback()
        calls = (self.root / "calls").read_text()
        for stage in ("before_stop", "before_restore", "before_start"):
            self.assertEqual(calls.count("rollback " + stage), 2 if stage == "before_start" else 1)
        for path, tokens in [(doc["preparation"]["path"], 0), (self.dest, 8), (self.root / "db/qsuite.db", 8)]:
            with sqlite3.connect(path) as db:
                self.assertEqual(db.execute("SELECT tokens FROM task_stats").fetchone(), (tokens,))
        self.assertTrue(Path(doc["preparation"]["path"]).exists())

    def test_telemetry_preserved(self):
        self.deploy("telemetry", success=True)
        with sqlite3.connect(self.dest) as db:
            self.assertEqual(db.execute("SELECT n FROM worker_metrics").fetchall(), [(1,)])

    def test_busy_rotation_and_market_locks(self):
        import fcntl

        for lock in ("market/.lock", "backups/.backup.lock"):
            with self.subTest(lock=lock), (self.root / lock).open("ab") as fp:
                fcntl.flock(fp, fcntl.LOCK_EX)
                self.assertNotIn("storage backup", self.deploy("ok"))
                self.assertFalse(self.dest.exists())

    def test_keep_old_recovery_point(self):
        self.env["DEPLOY_PRE_RELEASE_BACKUP_KEEP"] = "1"
        self.assertNotIn("storage backup", self.deploy("limited"))
        self.assertFalse(self.dest.exists())

    def test_verified_backup_and_redeploy(self):
        self.deploy("stopped")
        calls = self.deploy("ok", success=True)
        self.assertLess(calls.index("storage backup"), calls.index("storage check"))
        self.assertLess(calls.index("storage check"), calls.index("/qsuite:latest"))
        self.assertLess(calls.index("/qsuite-worker:latest"), calls.index("up -d qsuited"))
        before = snapshot.isolated_db(self.dest)
        calls = self.deploy("ok", "--force-redeploy", success=True)
        self.assertNotIn("storage backup", calls)
        self.assertEqual(snapshot.isolated_db(self.dest), before)
        for line in self.ledger.read_text().splitlines()[-2:]:
            self.assertEqual(json.loads(line)["pre_migration_backup"], str(self.dest))

    def test_failure_after_verified_backup(self):
        calls = self.deploy("up")
        self.assertEqual(calls.count("up -d qsuited"), 1)
        entry = json.loads(self.ledger.read_text().splitlines()[-1])
        self.assertEqual(entry["result"], "failed")
        self.assertEqual(entry["pre_migration_backup"], str(self.dest))
        self.assertTrue(self.dest.is_file())

    def test_first_deploy_requires_empty_home(self):
        self.ledger.unlink()
        (self.root / ".last_deployed_sha").unlink()
        self.deploy("ok")
        (self.root / "db/qsuite.db").unlink()
        calls = self.deploy("ok", success=True)
        self.assertNotIn("storage backup", calls)
        self.assertIn("up -d qsuited", calls)

    def test_without_migration(self):
        calls = self.deploy("normal", success=True)
        self.assertNotIn("storage backup", calls)
        self.assertIn("up -d qsuited", calls)
        self.assertIsNone(json.loads(self.ledger.read_text().splitlines()[-1])["pre_migration_backup"])


class SnapshotTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = root = Path(tmp.name).resolve()
        seed(root)
        self.market = root / "market"
        self.db = root / "db/qsuite.db"

    def test_require_real_unique_paths_and_unshadowed_bind(self):
        good = dict(Source=str(self.root), Destination="/data/qsuite", Type="bind", RW=True)
        snapshot.bind(self.root, [good])
        for mounts in ([], [good, good], [dict(good, RW=False)], [dict(good, Source="/wrong")],
                       [dict(good, Type="volume")], [good, {"Destination": "/data/qsuite/db"}],
                       [good, {"Destination": "/data/qsuite/backups/a.db"}]):
            with self.subTest(mounts=mounts), self.assertRaises(ValueError):
                snapshot.bind(self.root, mounts)
        alias = self.root / "backups" / NAME
        alias.symlink_to(self.db)
        with self.assertRaises(ValueError):
            snapshot.isolated_db(alias)
        alias.unlink()
        os.link(self.db, alias)
        with self.assertRaises(ValueError):
            snapshot.isolated_db(alias)
        alias.unlink()
        Path(str(self.db) + "-wal").symlink_to(alias)
        with self.assertRaises(ValueError):
            snapshot.isolated_db(self.db)

    def test_concurrent_commit_and_replacement_between_short_reads(self):
        from unittest.mock import patch

        from scripts import migration_delta

        saved = self.root / "backup.db"
        saved.write_bytes(self.db.read_bytes())
        writer = sqlite3.connect(self.db)
        self.addCleanup(writer.close)
        self.assertEqual(writer.execute("PRAGMA journal_mode=WAL").fetchone(), ("wal",))
        migration_delta.check_no_delta(self.db, saved, online=True)
        read_rows = migration_delta._check_rows
        for fault, expected in (("commit", "committed"), ("replacement", "replaced|committed")):
            triggered = []

            def inject(live, static, table):
                read_rows(live, static, table)
                if table == "factors":
                    triggered.append(table)
                    if fault == "commit":
                        writer.execute("UPDATE factors SET id=2")
                        writer.commit()
                    else:
                        os.replace(self.root / "wrong.db", self.db)

            with self.subTest(fault=fault), patch.object(migration_delta, "_check_rows", inject):
                with self.assertRaisesRegex(ValueError, expected):
                    migration_delta.check_no_delta(self.db, saved, online=True)
                self.assertEqual(triggered, ["factors"])
                if fault == "commit":
                    writer.execute("UPDATE factors SET id=1")
                    writer.commit()

    def test_executable_identity_and_timeout(self):
        from unittest.mock import patch

        from scripts.migration_gate import FIELDS, Gate

        path = self.root / "operator"
        path.write_text(f"#!{sys.executable}\nimport json,sys\nd=json.load(sys.stdin)\nprint(d['stage'],d['nonce'])")
        path.chmod(0o700)
        doc = dict.fromkeys(FIELDS, "unit")
        with patch.dict(os.environ, QSUITE_MIGRATION_GATE=str(path)):
            gate = Gate()
            gate.check(doc, "deploy", "before_stop", "op", {})
            path.write_text("#!/bin/sh\nexit 0\n")
            with self.assertRaisesRegex(ValueError, "changed"):
                gate.check(doc, "deploy", "after_stop", "op", {})
            marker = self.root / "late-delivery"
            path.write_text(f"#!/bin/sh\n(sleep 0.6; touch {marker}) &\nwait\n")
            from scripts import migration_gate
            with patch.object(migration_gate, "GATE_TIMEOUT", 0.15):
                with self.assertRaisesRegex(ValueError, "migration gate failed"):
                    Gate().check(doc, "deploy", "before_stop", "op", {})
            import time
            time.sleep(0.65)
            self.assertFalse(marker.exists(), "gate descendant survived cancellation")

    def test_old_cli_supplemental_references(self):
        data = b"cas"
        sha = hashlib.sha256(data).hexdigest()
        blob = self.root / "blobs" / sha[:2] / sha
        blob.parent.mkdir(parents=True)
        blob.write_bytes(data)
        doc = stock_manifest(self.market, calendar_only=True)
        doc["tables"]["trading_calendar"] = market_file(self.market, "older")
        shard = self.market / "data/older.parquet"
        manifest = json.dumps(doc).encode()
        history = self.market / "manifest.history"
        history.mkdir()
        pin = hashlib.sha256(manifest).hexdigest()
        pinned = history / f"{pin}.json"
        pinned.write_bytes(manifest)
        db = sqlite3.connect(self.db)
        self.addCleanup(db.close)
        db.execute("INSERT INTO tasks VALUES(1, 'paused', 'combine')")
        cursor = {"shard_checkpoint": {"completed": {"k": {"signal_sha256": sha}}}}
        db.execute("INSERT INTO task_checkpoints VALUES(1,?,?)", [pin, json.dumps(cursor)])
        db.commit()

        def check():
            from unittest.mock import patch

            def local(*args, **kwargs):
                self.assertEqual(args[-3:], ("-c", snapshot.CAS_CHECK, "/data/qsuite"))
                proc = subprocess.run([sys.executable, "-c", args[-2], str(self.root)], text=True,
                                      input=kwargs["input"], capture_output=True)
                if proc.returncode:
                    raise ValueError("bad CAS")
                return proc.stdout.strip()

            with patch.object(snapshot, "run", local):
                return snapshot.check_extra_dependencies(self.root, self.market, self.db,
                                                         snapshot.datetime.now(snapshot.timezone.utc), B, self.root)
        self.assertEqual(check()[0][0], snapshot.digest(self.market / "manifest.json"))
        for path in (blob, shard, pinned):
            before = path.read_bytes()
            path.write_bytes(b"!" * len(before))
            with self.assertRaises(ValueError):
                check()
            path.write_bytes(before)
        db.execute("DELETE FROM task_checkpoints")
        blob.unlink()
        for kind in ("score_export", "market_stats"):
            result = dict(expires_at="2099-01-01T00:00:00Z", chunks=[dict(sha256=sha)])
            db.execute("DELETE FROM factor_eval_tasks")
            db.execute("INSERT INTO factor_eval_tasks VALUES(?,?)", [json.dumps(dict(kind=kind)), json.dumps(result)])
            db.commit()
            with self.assertRaises(ValueError):
                check()
        db.execute("DELETE FROM factor_eval_tasks")
        db.commit()
        crypto = self.market / "crypto"
        crypto.mkdir()
        (crypto / "manifest.json").write_bytes(manifest)
        with self.assertRaises((KeyError, ValueError)):
            check()

    def test_backup_lock_and_restore_headroom(self):
        from contextlib import ExitStack
        from unittest.mock import patch

        rotate = self.root / "backups"
        with ExitStack() as locks:
            snapshot.lock_dependencies(locks, self.db, self.market, rotate)
            with ExitStack() as contender, self.assertRaises(BlockingIOError):
                snapshot.lock_dependencies(contender, self.db, self.market, rotate)
        with patch.object(snapshot.shutil, "disk_usage") as usage:
            usage.return_value.free = 3 * self.db.stat().st_size // 2
            snapshot.headroom(self.db, self.root / "wrong.db")
            usage.return_value.free -= 1
            with self.assertRaises(ValueError):
                snapshot.headroom(self.db, self.root / "wrong.db")
