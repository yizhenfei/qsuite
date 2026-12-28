"""Failure injection at the last reversible point in the real release scripts."""

import hashlib
import json
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

from scripts import migration_files as files
from scripts import migration_snapshot as snapshot
from scripts import test_migration_snapshot as fixture
from scripts.migration_delta import JOBS_27
from scripts.migration_history import history_id, selected_snapshot

B, C = fixture.B, fixture.C

# Emulate a clean C shutdown that leaves the migration and possibly metering
# only in WAL. The immutable main file is intentionally still at jobs v26.
STOP_WRITE = """
import json, os, sqlite3
from pathlib import Path
root = Path(os.environ["D"])
path = root / "db/qsuite.db"
db = sqlite3.connect(path)
assert db.execute("pragma journal_mode=wal").fetchone() == ("wal",)
db.execute("pragma wal_autocheckpoint=0")
db.execute("INSERT INTO schema_migrations VALUES(?,?,?,?,'shutdown')", json.loads(os.environ["JOBS_27"]))
db.execute("CREATE TRIGGER mining_stats AFTER INSERT ON mining_round_metrics BEGIN SELECT 1; END")
if 'meter' in os.environ["FAULT"]:
    db.execute("UPDATE task_stats SET tokens=8")
db.commit()
assert db.execute("select max(version) from schema_migrations where namespace='jobs'").fetchone() == (27,)
Path(str(path) + "-shm").chmod(0o400)
os._exit(0)
"""

CHANGE_HISTORY = """
import json, os
from pathlib import Path
ledger = Path(os.environ["D"]) / "release-history.jsonl"
rows = ledger.read_text().splitlines(keepends=True)
fault = os.environ["FAULT"]
if fault == "repeat":
    rows.append(rows[-1])
elif fault == "replay_history":
    rows.insert(-1, rows[-2])
elif fault == "conflict":
    rows.insert(-1, json.dumps(dict(action="rollback", result="failed")) + "\\n")
elif fault == "baseline":
    rows = [r for r in rows if json.loads(r).get("target_sha") != os.environ["B"]]
elif fault == "prefix":
    del rows[0]
else:
    raise AssertionError(fault)
ledger.write_text("".join(rows))
"""

SPACE_PROBE = """
from pathlib import Path
import shutil
probe = shutil.disk_usage
def disk_usage(path):
    result = probe(path)
    return result._replace(free=0) if (Path(os.environ["D"]) / "full").exists() else result
shutil.disk_usage = disk_usage
"""


def crypto_manifest(base):
    kline = dict(fixture.market_file(base, "kline"), year=2024)
    return dict(schema_version=1, generated_at="2024-01-01T00:00:00Z", market="crypto",
                cutoff_time_ms=1704067200000, cutoff_time_utc="2024-01-01T00:00:00Z",
                intervals=["1m"], symbols=["ETHUSDT"],
                tables=dict(crypto_instrument=fixture.market_file(base, "instruments"),
                            crypto_kline={"1m": dict(row_count=1, partitions=[kline])}))


class EntryPoints(unittest.TestCase):
    def fixture(self, *, wal=False):
        case = fixture.DeployTest()
        case.setUp()
        self.addCleanup(case.doCleanups)
        if wal:
            case.env["JOBS_27"] = json.dumps(JOBS_27)
            (case.root / "on-stop").write_text(STOP_WRITE)
            with closing(sqlite3.connect(case.root / "db/qsuite.db")) as db:
                db.execute("CREATE TABLE mining_round_metrics(id)")
                db.executemany("INSERT INTO schema_migrations SELECT namespace,?,name,checksum_sha256,applied_at "
                               "FROM schema_migrations WHERE namespace='jobs' AND version=1",
                               [(v,) for v in range(2, 27)])
                db.commit()
            src = (fixture.ROOT / "crates/qsuite-jobs/src/store.rs").read_text()
            migration = src.split("version: 27,", 1)[1].split("},", 1)[0]
            (case.root / "migration").write_text("Migration {version: 27," + migration + "},\n")
            git = case.root / "bin/git"
            git.write_text(fixture.GIT.replace("  show)", """  show)
    if [[ "$2" == *:crates/qsuite-jobs/src/store.rs ]]; then
        echo 'pub const OLD_MIGRATIONS: &[Migration] = &['
        printf 'Migration {version: %s, sql: "first",},\\n' {1..26}
        if [[ "$2" == "$C":* ]]; then cat "$D/migration"; fi
        echo '];'
        exit 0
    fi"""))
        return case

    def start_c(self, direct, *, wal=False):
        case = self.fixture(wal=wal)
        case.deploy("up" if direct else "ok", success=not direct)
        (case.root / "up").touch()
        return case

    def change_docker(self, case, marker, extra):
        text = fixture.DOCKER
        if (case.root / "on-stop").exists():
            text = text.replace('touch "$D/stopped" ;;', '"$PY" "$D/on-stop"\n    touch "$D/stopped" ;;')
        self.assertEqual(text.count(marker), 1)
        (case.root / "bin/docker").write_text(text.replace(marker, marker + "\n    " + extra))

    def ssh_eof(self, case, *, forward):
        # Exit the remote shell successfully just after the backup receipt,
        # or at the last line before the rollback's Compose up.
        change = (r'/^    printf .*"\${verified}" .*3$/a exit 0' if forward
                  else r'/^printf .*QSUITE_STOP_SERVICE_BEGIN:/i exit 0')
        hook = """if [[ "$*" == "bash -s -- "* ]]; then
    sed '""" + change + """' | /bin/bash -c "$*"
    exit $?
fi
"""
        (case.root / "bin/ssh").write_text(fixture.SSH.replace('exec /bin/bash', hook + 'exec /bin/bash'))

    def test_cutover_rejects_missing_history_replayed_attempt_and_eof(self):
        for fault in ("repeat", "baseline", "prefix", "conflict", "replay_history", "eof"):
            with self.subTest(fault=fault):
                case = self.fixture()
                prefix = json.dumps(fixture.deployment("a" * 64)) + "\n"
                case.ledger.write_text(prefix + case.ledger.read_text())
                if fault == "replay_history":
                    case.deploy("stopped")
                if fault == "eof":
                    self.ssh_eof(case, forward=True)
                else:
                    (case.root / "change").write_text(CHANGE_HISTORY)
                    self.change_docker(case, "*'pull qsuited')", '"$PY" "$D/change"')
                proc, calls = case.run_deploy(fault)
                self.assertEqual(proc.returncode, 1, proc.stderr)
                self.assertIn("migration_snapshot", case.ledger.read_text())
                self.assertEqual("pull qsuited" in calls, fault != "eof")
                self.assertNotIn("up -d qsuited", calls)
                self.assertTrue((case.root / "stopped").exists())
                self.assertEqual((case.root / ".last_deployed_sha").read_text().strip(), B[:12])
                self.assertEqual(json.loads((case.root / "current_release.json").read_text())["stage"], "halted")
                self.assertFalse(any(r.get("target_sha") == C and r.get("result") == "succeeded"
                                     for r in map(json.loads, case.ledger.read_text().splitlines())))

    def test_rollback_requires_entire_prefix_before_stop_and_before_up(self):
        for direct in (False, True):
            with self.subTest(direct=direct):
                case = self.fixture()
                case.ledger.write_text(json.dumps(fixture.deployment("a" * 64)) + "\n" + case.ledger.read_text())
                case.deploy("up" if direct else "ok", success=not direct)
                (case.root / "up").touch()
                rows = case.ledger.read_text().splitlines(keepends=True)
                for remove in (0, 1):
                    case.ledger.write_text("".join(rows[:remove] + rows[remove + 1:]))
                    case.rollback("damaged", rc=2)
                case.ledger.write_text("".join(rows))
                (case.root / "change").write_text(CHANGE_HISTORY)
                self.change_docker(case, "*'pull qsuited')", '"$PY" "$D/change"')
                case.rollback("prefix", rc=1)
                self.assertEqual(case.ledger.read_text(), "".join(rows[1:]))
                self.assertTrue((case.root / "stopped").exists())

    def test_rollback_binds_wal_view_at_stop_and_after_restore(self):
        for direct in (False, True):
            for fault in ("missing", "missing_meter", "intact_meter", "archived", "replace", "ok"):
                with self.subTest(fault=fault, direct=direct):
                    case = self.start_c(direct, wal=True)
                    root = case.root
                    db = root / "db/qsuite.db"
                    original = db.stat().st_ino
                    evidence = root / "backups/rolled-back-isolated-rb"
                    history = case.ledger.read_bytes()
                    gate = root / "gate"
                    with gate.open("a") as stream:
                        stream.write("""
if stage == 'before_restore':
    path = root / 'db/qsuite.db'
    bare = sqlite3.connect(path.as_uri()+'?mode=ro&immutable=1', uri=True)
    assert bare.execute("select max(version) from schema_migrations where namespace='jobs'").fetchone() == (26,)
    assert bare.execute("select tokens from task_stats").fetchone() == (0,)
    for suffix in ('-wal','-shm'):
        sidecar = Path(str(path)+suffix)
        (root / ('saved'+suffix)).write_bytes(sidecar.read_bytes())
        if fault.startswith('missing'):
            sidecar.unlink()
""")
                    self.change_docker(case, "*'pull qsuited')", """
    cd "$D/backups/rolled-back-isolated-rb"
    if [[ "$FAULT" == archived ]]; then rm qsuite.db-wal qsuite.db-shm; fi
    if [[ "$FAULT" == replace ]]; then cp qsuite.db-wal tmp && mv tmp qsuite.db-wal; fi""")
                    result = case.rollback(fault, rc=0 if fault == "ok" else 1)
                    self.assertTrue((root / "saved-wal").stat().st_size)
                    if fault != "ok":
                        self.assertTrue(result["qsuited_stopped"])
                        self.assertEqual(case.ledger.read_bytes(), history)
                    if fault in ("missing", "missing_meter", "intact_meter"):
                        self.assertFalse(evidence.exists())
                        self.assertEqual(db.stat().st_ino, original)
                        self.assertFalse(list(db.parent.glob("*.restoring.*")))
                    else:
                        self.assertEqual((evidence / "qsuite.db").stat().st_ino, original)
                        self.assertEqual(db.read_bytes(), case.dest.read_bytes())
                        self.assertTrue((evidence / "stopped.json").is_file())
                    if fault in ("ok", "intact_meter"):
                        for suffix in ("-wal", "-shm"):
                            actual = (evidence if fault == "ok" else db.parent) / ("qsuite.db" + suffix)
                            self.assertEqual(actual.read_bytes(), (root / ("saved" + suffix)).read_bytes())

    def test_rollback_lost_receipts_space_and_health(self):
        for direct in (False, True):
            for fault in ("eof", "space", "health", "lost_stop", "unknown"):
                with self.subTest(fault=fault, direct=direct):
                    case = self.start_c(direct)
                    root = case.root
                    before = case.ledger.read_bytes()
                    if fault == "eof":
                        self.ssh_eof(case, forward=False)
                    elif fault == "space":
                        self.change_docker(case, "*'pull qsuited')", 'touch "$D/full"')
                    elif fault == "health":
                        (root / "bin/curl").write_text(fixture.CURL.replace('sha="$B"', '[[ -f "$D/up" ]] || exit 22\nsha="$B"'))
                    else:
                        hook = """if [[ "$*" == *'stop qsuited'* ]]; then
    /bin/bash -c "$*" >/dev/null 2>&1
    exit 255
fi
if [[ "$FAULT" == unknown && "$*" == 'docker inspect '* && -f "$D/stopped" ]]; then exit 255; fi
"""
                        (root / "bin/ssh").write_text(fixture.SSH.replace('exec /bin/bash', hook + 'exec /bin/bash'))
                    proc, calls = case.run_rollback(fault, fixture.PROBES + SPACE_PROBE)
                    lost = fault in ("lost_stop", "unknown")
                    self.assertEqual(proc.returncode, 2 if lost else 1, proc.stdout + proc.stderr)
                    self.assertEqual(calls.count("stop qsuited"), 1)
                    self.assertEqual(calls.count("up -d qsuited"), int(fault == "health"))
                    self.assertEqual((root / "stopped").exists(), fault != "health")
                    self.assertIs(json.loads(proc.stdout)["qsuited_stopped"], None if fault == "unknown" else fault != "health")
                    self.assertEqual(case.ledger.read_bytes(), before)
                    self.assertEqual((root / "backups/rolled-back-isolated-rb").exists(), not lost)
                    if fault == "space":
                        self.assertTrue((root / "full").exists())

    def test_redeploy_requires_proven_state_live_config_and_gate(self):
        for fault in ("no_gate", "missing", "unresolved", "late_config", "normal"):
            with self.subTest(fault=fault):
                case = self.fixture()
                plain = fault == "normal"
                case.deploy("normal" if plain else "ok", success=True)
                if fault == "missing":
                    case.ledger.unlink()
                if fault in ("no_gate", "normal"):
                    case.env.pop("QSUITE_MIGRATION_GATE")
                if fault == "unresolved":
                    progress = case.root / "current_release.json"
                    progress.write_text(json.dumps(dict(json.loads(progress.read_text()), stage="cutting_over")))
                proc, calls = case.run_deploy(fault, "--force-redeploy")
                self.assertEqual(proc.returncode, 0 if plain else 1, proc.stderr)
                self.assertEqual(calls.count("up -d qsuited"), int(plain))
                if fault == "late_config":
                    self.assertIn("deploy before_start", calls)
                    self.assertIn("pull qsuited", calls)
                if fault == "missing":
                    self.assertFalse(case.ledger.exists())

    def test_manual_resume_cannot_infer_the_original_from_a_static_copy(self):
        case = self.start_c(False)
        case.rollback("before_start", rc=1)
        evidence = case.root / "backups/rolled-back-isolated-rb"
        receipt = evidence / "stopped.json"
        sealed = receipt.read_bytes()
        for fault in ("missing", "substitute", "late_swap"):
            with self.subTest(fault=fault):
                if fault == "missing":
                    receipt.unlink()
                if fault == "substitute":
                    receipt.write_bytes(sealed)
                    receipt.chmod(0o600)
                    (evidence / "qsuite.db").rename(case.root / "original")
                    (evidence / "qsuite.db").write_bytes(case.dest.read_bytes())
                if fault == "late_swap":
                    # A new verified restore is needed after an inode/ctime change.
                    case = self.start_c(False)
                    case.rollback("before_start", rc=1)
                calls = case.root / "calls"
                calls.write_text("")
                history = case.ledger.read_bytes()
                proc = subprocess.run(
                    ["bash", str(fixture.ROOT / "scripts/deploy-prod.sh"), "--host", "isolated", "--compose-dir",
                     str(case.root), "--rollback", "--after-db-restore", "--release-id", "isolated-rb", "--health-timeout", "1"],
                    env=case.env | {"PYTHONPATH": str(case.root / "bin"), "FAULT": fault},
                    capture_output=True, text=True, timeout=20)
                self.assertEqual(proc.returncode, 1, proc.stdout + proc.stderr)
                self.assertNotIn("up -d qsuited", calls.read_text())
                self.assertEqual("pull qsuited" in calls.read_text(), fault == "late_swap")
                self.assertEqual(case.ledger.read_bytes(), history)

    def assert_final_gate(self, calls, action):
        first = calls.index(action + " pre_switch")
        pull = calls.index("pull qsuited", first)
        check = calls.index("storage check", pull)
        last = calls.index(action + " pre_up")
        self.assertLess(check, last)
        self.assertNotIn("up -d qsuited", calls)
        self.assertNotIn("pull qsuited", calls[last:])

    def test_fresh_external_decision_after_pull_and_dependency_checks(self):
        for fault in ("pre_up", "reuse"):
            case = self.fixture()
            case.env.update(QSUITE_MIGRATION_START_PHASE="pre_up", QSUITE_MIGRATION_PULL_RECEIPT="inherited")
            proc, calls = case.run_deploy(fault)
            self.assertEqual(proc.returncode, 1, proc.stderr)
            self.assert_final_gate(calls, "deploy")
            self.assertTrue((case.root / "stopped").exists())
            self.assertEqual(json.loads(case.ledger.read_text().splitlines()[-1])["result"], "failed")
        case = self.start_c(False)
        proc, calls = case.run_deploy("pre_up", "--force-redeploy")
        self.assertEqual(proc.returncode, 1, proc.stderr)
        self.assert_final_gate(calls, "deploy")
        for direct in (True, False):
            case = self.start_c(direct)
            history = case.ledger.read_bytes()
            case.rollback("reuse" if direct else "pre_up", rc=1)
            self.assert_final_gate((case.root / "calls").read_text(), "rollback")
            self.assertEqual(history, case.ledger.read_bytes())
            if direct:
                continue
            (case.root / "calls").write_text("")
            proc = subprocess.run(
                ["bash", str(fixture.ROOT / "scripts/deploy-prod.sh"), "--host", "isolated", "--compose-dir",
                 str(case.root), "--rollback", "--after-db-restore", "--release-id", "isolated-rb", "--health-timeout", "1"],
                env=case.env | {"PYTHONPATH": str(case.root / "bin"), "FAULT": "reuse"},
                capture_output=True, text=True, timeout=20)
            self.assertEqual(proc.returncode, 1, proc.stdout + proc.stderr)
            self.assert_final_gate((case.root / "calls").read_text(), "rollback")
            self.assertEqual(history, case.ledger.read_bytes())

    def test_disk_probe_after_pull_on_forward_path(self):
        case = self.fixture()
        self.change_docker(case, "*'pull qsuited')", 'touch "$D/full"')
        (case.root / "bin/sitecustomize.py").write_text(fixture.PROBES + SPACE_PROBE)
        case.env["PYTHONPATH"] = str(case.root / "bin")
        proc, calls = case.run_deploy("space")
        self.assertEqual(proc.returncode, 1, proc.stderr)
        self.assertTrue((case.root / "full").exists())
        self.assertNotIn("up -d qsuited", calls)
        self.assertTrue((case.root / "stopped").exists())

    def test_failed_transport_after_readiness_never_retries_or_records_success(self):
        case = self.fixture()
        hook = """if [[ "$*" == "bash -s -- "* && "${*: -2:1}" == start ]]; then
    /bin/bash -c "$*" || exit $?
    exit 255
fi
"""
        (case.root / "bin/ssh").write_text(fixture.SSH.replace('exec /bin/bash', hook + 'exec /bin/bash'))
        proc, calls = case.run_deploy("transport")
        self.assertEqual(proc.returncode, 1, proc.stderr)
        self.assertEqual(calls.count("up -d qsuited"), 1)
        self.assertTrue((case.root / "up").exists())
        self.assertEqual(json.loads(case.ledger.read_text().splitlines()[-1])["result"], "failed")

    def test_incompatible_backup_or_unreadable_references_block_both_rollbacks(self):
        for direct in (False, True):
            case = self.fixture()
            crypto = case.root / "market/crypto"
            (crypto / "manifest.json").parent.mkdir()
            manifest = crypto_manifest(crypto)
            (crypto / "manifest.json").write_text(json.dumps(manifest))
            case.deploy("up" if direct else "ok", success=not direct)
            (case.root / "up").touch()
            original = case.ledger.read_bytes()
            for broken in ("migration", "instrument", "kline"):
                with self.subTest(direct=direct, broken=broken):
                    if broken == "migration":
                        rows = list(map(json.loads, original.splitlines()))
                        proof = rows[-2]["migration_snapshot"]
                        for record in (proof, proof["preparation"]):
                            record["schema_sha256"] = "a" * 64
                        case.ledger.write_text("".join(json.dumps(row) + "\n" for row in rows))
                    else:
                        obj = crypto / f"data/{'kline' if broken == 'kline' else 'instruments'}.parquet"
                        obj.rename(crypto / "aside")
                    case.rollback(rc=2)
                    if broken == "migration":
                        case.ledger.write_bytes(original)
                    else:
                        (crypto / "aside").rename(obj)
                    self.assertFalse((case.root / "stopped").exists())


class Evidence(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        fixture.seed(self.root)
        self.db = self.root / "db/qsuite.db"
        self.market = self.root / "market"

    def test_exact_start_receipt_streams(self):
        token, attempt = "1" * 32, "2" * 32
        for command, args, expected in (
            ("check-prepared", [token, C, attempt], snapshot.prepared_receipt(token, C, attempt)),
            ("check-start", [token, B], snapshot.start_receipt(token, B)),
        ):
            first, last = expected.splitlines(keepends=True)
            for data in (expected, b"", first, last, first + first + last, last + first,
                         expected[:-1], expected.replace(token.encode(), b"3" * 32), expected + b"extra\n"):
                with self.subTest(command=command, data=data):
                    proc = subprocess.run([sys.executable, snapshot.__file__, command, *args],
                                          input=data, capture_output=True)
                    self.assertEqual(proc.returncode == 0, data == expected)

    def test_history_requires_unique_bound_attempt_in_current_chain_only(self):
        prefix = [fixture.deployment("a" * 64), fixture.deployment(B)]
        failure = fixture.deployment(C, B, result="failed", snapshot_attempt="e" * 32,
                                     snapshot_phase="before_backup", pre_migration_backup=None)
        proof = dict(target_sha=C, prev_sha=B, attempt="d" * 32, sha256="f" * 64, path="point")
        for prior, valid in ((prefix, True), (prefix + [failure], True), ([prefix[0]], False),
                             (prefix + [failure, failure], False),
                             (prefix + [dict(failure, snapshot_attempt=proof["attempt"])], False),
                             (prefix + [dict(failure, prev_sha="a" * 64)], False)):
            doc = dict(proof, history_sha256=history_id(prior))
            rows = [*prior, {"migration_snapshot": doc}]
            if valid:
                self.assertEqual(selected_snapshot(rows, B, C, preparing=True)[0], doc)
            else:
                with self.assertRaises(ValueError):
                    selected_snapshot(rows, B, C, preparing=True)
        old_pair = [fixture.deployment("a" * 64), dict(failure, target_sha="a" * 64), fixture.deployment(B)]
        doc = dict(proof, history_sha256=history_id(old_pair))
        self.assertEqual(selected_snapshot([*old_pair, {"migration_snapshot": doc}], B, C, preparing=True)[0], doc)

    def test_files_detect_missing_new_and_same_name_replacements(self):
        empty = files.raw_files(self.db)
        self.assertEqual(empty[1:], [None, None])
        for suffix in ("-shm", "-wal"):
            Path(str(self.db) + suffix).write_bytes(b"sidecar")
        with self.assertRaises(ValueError):
            files.check_identity(self.db, empty)
        for suffix in files.SUFFIXES:
            path = Path(str(self.db) + suffix)
            old = files.raw_files(self.db)
            path.rename(self.root / "original")
            with self.assertRaises((ValueError, FileNotFoundError)):
                files.raw_files(self.db)
            path.write_bytes((self.root / "original").read_bytes())
            with self.assertRaises(ValueError):
                files.check_moved(old, files.raw_files(self.db))
            (self.root / "original").unlink()
            old = files.raw_files(self.db)
            path.write_bytes(b"x" * path.stat().st_size)
            with self.assertRaises(ValueError):
                files.check_moved(old, files.raw_files(self.db))

    def test_remaining_headroom_accounts_for_the_installed_copy_once(self):
        saved = self.root / "wrong.db"
        for size in (0, 32768):
            for suffix in ("-shm", "-wal"):
                if size:
                    Path(str(saved) + suffix).write_bytes(b"0" * size)
            sealed = files.raw_files(saved)
            required = (3 * sum(f[2] for f in sealed if f) + 1) // 2 - self.db.stat().st_size
            with patch.object(snapshot.shutil, "disk_usage") as usage:
                usage.return_value.free = required
                snapshot.restored_headroom(self.db, saved, sealed)
                usage.return_value.free -= 1
                with self.assertRaises(ValueError):
                    snapshot.restored_headroom(self.db, saved, sealed)
                usage.side_effect = OSError("unavailable")
                with self.assertRaises(OSError):
                    snapshot.restored_headroom(self.db, saved, sealed)

    def test_source_checksums_ignore_name_and_time_only(self):
        correct = hashlib.sha256(b"first").hexdigest()
        expected = snapshot.identifier(sorted((name, 1, correct) for name in snapshot.MIGRATIONS))
        with closing(sqlite3.connect(self.db)) as db:
            db.execute("UPDATE schema_migrations SET name='historic',applied_at='earlier'")
            db.commit()
            snapshot.migration_rows(self.db, "1,1,1,1", expected)
            for ns in snapshot.MIGRATIONS:
                db.execute("UPDATE schema_migrations SET checksum_sha256='wrong' WHERE namespace=?", [ns])
                db.commit()
                with self.assertRaises(ValueError):
                    snapshot.migration_rows(self.db, "1,1,1,1", expected)
                db.execute("UPDATE schema_migrations SET checksum_sha256=?", [correct])
                db.commit()

    def test_typed_current_and_pinned_stock_and_crypto(self):
        def check():
            return snapshot.check_extra_dependencies(self.root, self.market, self.db,
                                                     snapshot.datetime.now(snapshot.timezone.utc), B, self.root)

        self.assertIsNone(check()[0][1])
        with closing(sqlite3.connect(self.db)) as conn:
            conn.execute("ALTER TABLE factors ADD COLUMN market TEXT DEFAULT 'cn_a'")
            conn.execute("INSERT INTO factors VALUES(2,'crypto')")
            conn.commit()
            with self.assertRaises(ValueError):
                check()
            crypto = self.market / "crypto"
            crypto.mkdir()
            current = crypto_manifest(crypto)
            pointer = crypto / "manifest.json"
            for broken in (dict(schema_version=1, tables={"crypto_kline": {}}),
                           dict(current, market="cn_a"), dict(current, symbols="ETHUSDT"),
                           dict(current, tables={"crypto_kline": current["tables"]["crypto_kline"]}),
                           dict(current, tables=current["tables"] | {"crypto_kline": {"1m": {"row_count": 1, "partitions": []}}})):
                pointer.write_text(json.dumps(broken))
                with self.assertRaises((KeyError, ValueError, TypeError)):
                    check()
            pointer.write_text(json.dumps(current))
            self.assertEqual(check()[0][1], snapshot.digest(pointer))
            stock = self.market / "manifest.json"
            original = stock.read_bytes()
            early = fixture.stock_manifest(self.market, calendar_only=True)
            stock.write_text(json.dumps(early))
            with self.assertRaises((KeyError, ValueError)):
                check()
            stock.write_bytes(original)
            pinned = crypto_manifest(crypto)
            pinned["tables"]["crypto_instrument"] = fixture.market_file(crypto, "historic")
            for index, (base, doc) in enumerate(((self.market, early), (crypto, pinned)), start=1):
                file = json.dumps(doc).encode()
                pin = hashlib.sha256(file).hexdigest()
                history = base / "manifest.history"
                history.mkdir()
                (history / (pin + ".json")).write_bytes(file)
                conn.execute("INSERT INTO tasks VALUES(?,'paused','other')", [index])
                conn.execute("INSERT INTO task_checkpoints VALUES(?,?,'{}')", [index, pin])
            conn.commit()
            check()
            (crypto / "data/historic.parquet").unlink()
            with self.assertRaises(FileNotFoundError):
                check()
