"""Migration gates shipped to the Compose host on stdin. No secrets leave the host."""

import base64
import fcntl
import hashlib
import json
import os
import re
import shutil
import sqlite3
import stat
import subprocess
import sys
import tempfile
import tomllib
from contextlib import ExitStack, closing
from datetime import datetime, timezone
from pathlib import Path

# The caller ships the exact same checks over SSH as one self-contained program.
if __name__ != "remote_guard":
    if __package__:
        from .migration_history import selected_snapshot
        from .migration_gate import snapshot_id
    else:
        from migration_history import selected_snapshot
        from migration_gate import snapshot_id
    DELTA = Path(__file__).with_name("migration_delta.py").read_text(encoding="utf-8")


def bundle():
    history = Path(__file__).with_name("migration_history.py").read_text(encoding="utf-8")
    gate = Path(__file__).with_name("migration_gate.py").read_text(encoding="utf-8")
    return ("__name__ = 'remote_guard'\n" + gate + "\n" + history + "\nDELTA = " + repr(DELTA) + "\n"
            + Path(__file__).read_text(encoding="utf-8"))


def identifier(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def configuration(root):
    return identifier([digest(root / "qsuited.toml"), digest(root / "docker-compose.yml"),
                       digest(root / ".env") if exists(root / ".env") else None])


MOUNT = Path("/data/qsuite")
CONFIG = str(MOUNT / "qsuited.toml")
COMMAND = ["qsuited", "--config", CONFIG]
MIGRATIONS = {
    "jobs": "qsuite-jobs/src/store.rs",
    "tasks": "qsuite-storage/src/tasks/migration.rs",
    "factor": "qsuite-factor-service/src/store.rs",
    "backtest": "qsuite-backtest-store/src/store.rs",
}


def require(ok, message):
    if not ok:
        raise ValueError(message)


def run(*args, **kwargs):
    kwargs.setdefault("stderr", subprocess.PIPE)
    return subprocess.run(args, check=True, stdout=subprocess.PIPE, text=True, **kwargs).stdout.strip()


def versions(commit):
    """Use B's migration arrays. The C checkout may already be several versions ahead."""
    # An exporter that acquires the DB directory itself must never run
    # under an outer rotation lock. Its lock protocol needs separate review.
    maintenance = run("git", "show", f"{commit}:crates/qsuite-jobs/src/maintenance.rs")
    require("fn database_lock(" not in maintenance, "incompatible backup lock ordering")
    result = []
    for path in MIGRATIONS.values():
        src = run("git", "show", f"{commit}:crates/{path}")
        array = src.split("_MIGRATIONS: &[Migration] = &[", 1)[1].split("\n];", 1)[0]
        sequence = [int(v) for v in re.findall(r"\bversion:\s*(\d+),", array)]
        require(sequence and sequence == list(range(1, len(sequence) + 1)), f"unknown migrations in {path}")
        result.append(str(len(sequence)))
    return ",".join(result)


def exists(path):
    try:
        path.lstat()
        return True
    except FileNotFoundError:
        return False


def regular(path, *, unique=False):
    st = path.lstat()
    require(stat.S_ISREG(st.st_mode) and path.resolve(strict=True) == path, f"unsafe file: {path}")
    require(not unique or st.st_nlink == 1, f"multiple links: {path}")
    return st


def digest(path):
    before = regular(path)
    with path.open("rb") as stream:
        result = hashlib.file_digest(stream, "sha256").hexdigest()
    after = regular(path)
    require(os.path.samestat(before, after) and before.st_ctime_ns == after.st_ctime_ns, f"changed: {path}")
    return result


def isolated_db(path):
    st = regular(path, unique=True)
    require(st.st_size > 0, f"empty database: {path}")
    for suffix in ("-wal", "-shm", "-journal"):
        require(not exists(Path(str(path) + suffix)), f"unexpected sidecar: {path}{suffix}")
    return [st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns]


def bind(root, mounts, *, compose=False):
    key = "target" if compose else "Destination"
    bindings = [m for m in mounts if Path(m[key]) == MOUNT]
    require(len(bindings) == 1, "missing or ambiguous qsuited data mount")
    m = bindings[0]
    if compose:
        ok = m["type"] == "bind" and not m.get("read_only") and m["source"] == str(root)
    else:
        ok = m["Type"] == "bind" and m["RW"] is True and m["Source"] == str(root)
    require(ok and not any(MOUNT in Path(m[key]).parents for m in mounts), "wrong or shadowed qsuited bind")


def layout(root):
    require(root.resolve(strict=True) == root, "non-canonical compose directory")
    service = json.loads(run("docker", "compose", "-f", "docker-compose.yml", "config",
                             "--format", "json", cwd=root))["services"]["qsuited"]
    require(service["command"] == COMMAND, "unexpected qsuited command")
    bind(root, service["volumes"], compose=True)
    config = root / "qsuited.toml"
    regular(config)
    paths = tomllib.loads(config.read_text())["paths"]

    def host_path(value):
        path = MOUNT / value
        require(".." not in path.parts, "non-canonical storage path")
        host = root / path.relative_to(MOUNT)
        require(host.resolve() == host, f"redirected storage path: {host}")
        return host

    home = host_path(paths["home_dir"])
    require(not home.is_relative_to(root / "backups"), "home cannot be inside release backups")
    market = host_path(paths.get("market_dir", MOUNT / home.relative_to(root) / "market"))
    rotate = host_path(paths.get("backup_dir", MOUNT / home.relative_to(root) / "backups"))
    db = home / "db" / "qsuite.db"
    require(db.parent.resolve() == db.parent, "redirected database directory")
    return db, market, rotate


def check_empty(root):
    db, _, _ = layout(root)
    for folder in {root, root / "db", db.parent, db.parent.parent}:
        for name in ("qsuite.db", "jobs.db", "factors.db", "backtest.db"):
            for suffix in ("", "-wal", "-shm", "-journal"):
                require(not exists(folder / (name + suffix)), "database present without a release baseline")
    require(not exists(root / ".last_deployed_sha"), "unresolved deployment marker")
    require(not run("docker", "ps", "-a", "--filter", "name=^/qsuited$", "--format", "{{.ID}}"),
            "existing qsuited without a release baseline")


# The configuration file may have been edited since startup. Require a qsuited
# process in the inspected container to actually have this host database open.
OPEN_DB = """
import os, pathlib, sys
db = pathlib.Path(sys.argv[1])
s = db.stat()
if (s.st_dev, s.st_ino) != tuple(map(int, sys.argv[2:])):
    sys.exit('different mounted database')
for process in pathlib.Path('/proc').glob('[0-9]*'):
    try:
        if (process / 'comm').read_text().strip() == 'qsuited':
            for fd in (process / 'fd').iterdir():
                if os.path.samestat(s, fd.stat()):
                    print('open')
                    sys.exit(0)
    except FileNotFoundError:
        continue
sys.exit('qsuited does not have the configured database open')
"""


def old_image(prev):
    image = run("docker", "image", "inspect", "--format", "{{.Id}}", f"127.0.0.1:5000/qsuite:{prev[:12]}")
    require(re.fullmatch("sha256:[0-9a-f]{64}", image), "invalid baseline image ID")
    return image


def source(root, db, prev):
    inspect = '[{{json .Id}},{{json .Image}},{{json .State.Running}},{{json .State.StartedAt}},{{json .Config.Cmd}},{{json .Mounts}}]'
    cid, image, running, started, cmd, mounts = json.loads(run("docker", "inspect", "--format", inspect, "qsuited"))
    require(running is True and re.fullmatch("[0-9a-f]{64}", cid) and cmd == COMMAND, "old qsuited is not running as expected")
    bind(root, mounts)
    require(image == old_image(prev), "running image differs from baseline")
    health = json.loads(run("curl", "--noproxy", "*", "-fsS", "--max-time", "3", "http://127.0.0.1:7878/api/health"))
    require(health["status"] == "ok" and health["build_id"] == f"{prev[:12]}-linux-x86_64", "wrong running build")
    st = regular(db, unique=True)
    opened = run("docker", "exec", cid, "python3", "-c", OPEN_DB, str(MOUNT / db.relative_to(root)), str(st.st_dev), str(st.st_ino))
    require(opened == "open", "could not establish database identity")
    return dict(container_id=cid, image_id=image, started_at=started, restart_count=0,
                db_dev=st.st_dev, db_ino=st.st_ino)


def migration_rows(path, expected, *, live=False):
    # Do not hold a read transaction on the live WAL while checking large files.
    uri = path.as_uri() + "?mode=ro" + ("" if live else "&immutable=1")
    with closing(sqlite3.connect(uri, uri=True)) as conn:
        conn.execute("PRAGMA query_only=ON")
        rows = conn.execute("SELECT namespace,version,name,checksum_sha256,applied_at "
                            "FROM schema_migrations ORDER BY namespace,version").fetchall()
        require(conn.execute("SELECT 1 FROM factors LIMIT 1").fetchone(), "empty factors table")
    counts = dict(zip(MIGRATIONS, map(int, expected.split(",")), strict=True))
    require(all(v > 0 for v in counts.values()), "invalid baseline versions")
    require([(ns, v) for ns, v, *_ in rows] == sorted((ns, i) for ns, n in counts.items() for i in range(1, n + 1)),
            "database schema does not match the old release")
    return rows


def lock_dependencies(stack, db, market, rotate):
    # Match the DB-directory -> rotation lock order. Never wait for either.
    fd = os.open(db.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    stack.callback(os.close, fd)
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    # B's explicit --dest skips the normal daily/weekly rotation lock.
    require(rotate.is_dir(), "configured backup directory missing")
    for path, mode in ((rotate / ".backup.lock", fcntl.LOCK_EX),
                       (market / ".lock", fcntl.LOCK_SH), (market / "crypto/.lock", fcntl.LOCK_SH)):
        if mode == fcntl.LOCK_SH and not exists(path):
            continue
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        stack.callback(os.close, fd)
        require(os.path.samestat(os.fstat(fd), regular(path, unique=True)), "invalid backup/market lock")
        fcntl.flock(fd, mode | fcntl.LOCK_NB)


def check_market_files(base, manifest, seen):
    def walk(node):
        if isinstance(node, list):
            for value in node:
                walk(value)
        if not isinstance(node, dict):
            return
        if "path" in node or "sha256" in node:
            path = base / node["path"]
            require(path.is_relative_to(base) and ".." not in path.parts, "market file outside snapshot")
            key = (path, node["sha256"], node["byte_size"])
            if key not in seen:
                require(regular(path).st_size == node["byte_size"] and digest(path) == node["sha256"],
                        f"invalid market file: {path}")
                seen.add(key)
        else:
            for value in node.values():
                walk(value)

    doc = json.loads(manifest.read_bytes())
    require(doc["schema_version"] == 1 and doc["tables"], "invalid market manifest")
    walk(doc["tables"])


def manifest_ids(market):
    crypto = market / "crypto/manifest.json"
    return [digest(market / "manifest.json"), digest(crypto) if exists(crypto) else None]


CAS_CHECK = """
import hashlib, json, os, stat, sys
from pathlib import Path

root = Path(sys.argv[1])
for sha in json.load(sys.stdin):
    path = root / "blobs" / sha[:2] / sha
    st = path.lstat()
    if not stat.S_ISREG(st.st_mode) or not st.st_size or path.resolve(strict=True) != path:
        sys.exit("invalid checkpoint/export CAS path")
    with path.open("rb") as f:
        if hashlib.file_digest(f, "sha256").hexdigest() != sha or st.st_ctime_ns != path.stat().st_ctime_ns:
            sys.exit("invalid checkpoint/export CAS")
print("verified")
"""


def check_extra_dependencies(root, market, snapshot, as_of, image, mount):
    """Complete the old storage check with active checkpoints, exports, pins and crypto."""
    blobs, pins = set(), set()
    with closing(sqlite3.connect(snapshot.as_uri() + "?mode=ro&immutable=1", uri=True)) as conn:
        require(not conn.execute("""
            SELECT 1 FROM tasks WHERE status IS NULL OR status NOT IN
            ('queued','running','pausing','paused','cancelling','completed','failed','cancelled') LIMIT 1
        """).fetchone(), "unrecognized task status")
        for kind, pin, raw in conn.execute("""
            SELECT t.kind, c.snapshot_ref, c.cursor_json FROM task_checkpoints c
            JOIN tasks t USING(task_id) WHERE t.status IN ('queued','running','pausing','paused','cancelling')
        """):
            if pin is not None:
                pins.add(pin.lower())
            if kind in ("gru", "combine"):
                completed = json.loads(raw).get("shard_checkpoint", {}).get("completed", {})
                for entry in completed.values():
                    for key in ("model_sha256", "signal_sha256"):
                        if entry.get(key) is not None:
                            blobs.add(entry[key].lower())
        for raw, in conn.execute("""
            SELECT result_summary_json FROM factor_eval_tasks
            WHERE json_extract(request_json,'$.kind') IN ('score_export','market_stats')
              AND result_summary_json IS NOT NULL
        """):
            result = json.loads(raw)
            if datetime.fromisoformat(result["expires_at"]) > as_of:
                blobs.update(chunk["sha256"] for chunk in result["chunks"])
        # B's storage check verifies these primary hashes. Include the complete
        # set in the receipt, along with the extra objects checked below.
        primary = set()
        for table in ("factor_combine_specs", "factor_combine_segment_models", "factor_lgbm_specs",
                      "factor_gru_specs", "factor_gru_segment_models", "factor_fingerprints", "backtest_archive_chunks"):
            column = "blob_sha256" if table in ("factor_fingerprints", "backtest_archive_chunks") else "model_blob_sha256"
            if conn.execute("SELECT 1 FROM pragma_table_info(?) WHERE name=?", (table, column)).fetchone():
                primary.update(sha for sha, in conn.execute(f"SELECT DISTINCT {column} FROM {table} WHERE {column} != ''"))
    require(all(re.fullmatch("[0-9a-f]{64}", sha) for sha in primary | blobs), "invalid CAS reference")
    if blobs:
        result = run("docker", "run", "--rm", "-i", "--network", "none", "--read-only",
                     "-v", f"{mount}:{MOUNT}:ro", "--entrypoint", "python3", image, "-c", CAS_CHECK,
                     str(MOUNT / root.relative_to(mount)), input=json.dumps(sorted(blobs)))
        require(result == "verified", "CAS verification did not complete")
    current, crypto_id = manifest_ids(market)
    crypto = market / "crypto/manifest.json"
    seen = set()
    if crypto_id:
        check_market_files(crypto.parent, crypto, seen)
    for pin in pins - {current, crypto_id}:
        require(re.fullmatch("[0-9a-f]{64}", pin), "invalid snapshot pin")
        matches = [base for base in (market, crypto.parent) if exists(base / f"manifest.history/{pin}.json")]
        require(len(matches) == 1, "missing or ambiguous pinned manifest")
        manifest = matches[0] / f"manifest.history/{pin}.json"
        require(digest(manifest) == pin, "pinned manifest digest mismatch")
        check_market_files(matches[0], manifest, seen)
    return [current, crypto_id], identifier({"cas": sorted(primary | blobs), "pins": sorted(pins)})


def storage_check(root, db, image, live):
    # Hide live WAL/SHM from B. Its storage check canonicalizes the DB path,
    # uses immutable SQLite, checks FKs, model/fingerprint/archive CAS and A shares.
    with tempfile.TemporaryDirectory(dir=root / "backups") as tmp:
        overlay = []
        if live != db:
            (Path(tmp) / "qsuite.db").symlink_to(MOUNT / db.relative_to(root))
            overlay = ["-v", f"{tmp}:{MOUNT / live.parent.relative_to(root)}:ro"]
        output = run("docker", "run", "--rm", "--network", "none", "--read-only",
                     "-v", f"{root}:{MOUNT}:ro", *overlay,
                     "--entrypoint", "qsuited", image, "storage", "check", "--config", CONFIG)
    lines = output.splitlines()
    require(all(any(re.fullmatch(label + r" blobs: ok \(\d+ verified\)", line) for line in lines)
                for label in ("Model", "Fingerprint", "Backtest archive"))
            and "Database integrity and foreign keys: ok" in lines and f"Database size: {db.stat().st_size} bytes" in lines
            and any(line.startswith("Market snapshot: ok (") for line in lines), "old storage check did not verify snapshot")


def headroom(db, snapshot, *, remaining=0):
    size = regular(db, unique=True).st_size
    for suffix in ("-wal", "-shm"):
        path = Path(str(db) + suffix)
        if exists(path):
            size += regular(path).st_size
    require(db.stat().st_dev == snapshot.stat().st_dev, "rollback evidence requires same filesystem")
    # Each --dest publishes its temporary DB without a second full-sized copy.
    size = max(size, snapshot.stat().st_size)
    extra = Path(str(db) + "-shm")
    reserve = extra.stat().st_size if remaining and exists(extra) else 0
    require((shutil.disk_usage(db.parent).free - reserve) * 2 >= (3 + 2 * remaining) * size,
            "insufficient rollback space")


def snapshot_path(root, prev, target):
    for sha in (prev, target):
        require(re.fullmatch("[a-f0-9]{40}|[a-f0-9]{64}", sha), "missing full release SHA")
    require(prev[:12] != target[:12], "ambiguous release tags")
    return root / "backups" / f"pre-release-{prev[:12]}-to-{target[:12]}.db"


def preparation_path(root, attempt):
    require(re.fullmatch("[a-f0-9]{32}", attempt), "invalid migration attempt")
    return root / "backups" / f"migration-{attempt}.db"


def require_absent(path):
    for suffix in ("", "-wal", "-shm", "-journal"):
        require(not exists(Path(str(path) + suffix)), "backup or sidecar already exists")


def seal_generation(db):
    """Do not open SQLite here. In particular even mode=ro may modify a writable SHM."""
    require(not exists(Path(str(db) + "-journal")), "unexpected rollback journal")
    files = generation(db)
    require((files[1] is None) == (files[2] is None), "incomplete WAL/SHM generation")
    hashes = [digest(Path(str(db) + suffix)) if identity else None
              for suffix, identity in zip(("", "-wal", "-shm"), files, strict=True)]
    require(files == generation(db), "stopped generation changed during sealing")
    return dict(files=files, sha256=hashes)


def finalize(root, pre):
    require(pre["role"] == "preparation", "expected a preparation snapshot")
    db, market, rotate = layout(root)
    path = snapshot_path(root, pre["prev_sha"], pre["target_sha"])
    with ExitStack() as locks:
        instance_lock(locks, db)
        lock_dependencies(locks, db, market, rotate)
        assert_instance(pre["source"], running=False)
        check_files(root, db, market, pre)
        require(seal_generation(db) == pre["stopped_files"], "stopped generation changed")
        require_absent(path)
        headroom(db, Path(pre["path"]), remaining=1)
        require(digest(Path(pre["path"])) == pre["sha256"], "preparation snapshot changed")
        dest = str(MOUNT / "backups" / path.name)
        started = datetime.now(timezone.utc)
        # The original DB and WAL bind mounts are read-only. Only the copy
        # of SHM in a private directory can be rebuilt by SQLite.
        with tempfile.TemporaryDirectory(dir=path.parent) as tmp:
            db_mount = MOUNT / db.relative_to(root)
            mounts = ["-v", f"{root}:{MOUNT}:ro", "-v", f"{path.parent}:{MOUNT}/backups",
                      "-v", f"{tmp}:{db_mount.parent}", "-v", f"{db}:{db_mount}:ro"]
            if pre["stopped_files"]["files"][1]:
                mounts += ["-v", f"{db}-wal:{db_mount}-wal:ro"]
                copy = Path(tmp) / "qsuite.db-shm"
                shutil.copyfile(str(db) + "-shm", copy)
                require(digest(copy) == pre["stopped_files"]["sha256"][2], "SHM changed before backup")
            start = Path(tmp).stat().st_mtime_ns
            output = run("docker", "run", "--rm", "--network", "none", "--read-only", *mounts,
                         "--entrypoint", "qsuited", pre["source"]["image_id"], "storage", "backup",
                         "--config", CONFIG, "--dest", dest)
        require(output == f"Backup: {dest}", "missing final backup receipt")
        identity = isolated_db(path)
        require(identity[3] >= start and identity[:2] != pre["file"][:2], "stale or reused final point")
        doc = dict(pre, role="final", preparation_id=snapshot_id(pre), preparation_sha256=pre["sha256"],
                   preparation=pre, as_of=started.isoformat(), completed_at=datetime.now(timezone.utc).isoformat(),
                   path=str(path), file=identity, sha256=digest(path))
        del doc["objects"]
        doc["objects"] = verify_data(root, db, market, doc, path)
        check_delta(root, db, doc, online=False)
        require(seal_generation(db) == pre["stopped_files"], "original database or WAL/SHM mutated")
        assert_instance(pre["source"], running=False)
        headroom(db, path)
        return doc


def create(root, prev, target, expected, attempt, release_id, keep):
    final_path = snapshot_path(root, prev, target)
    path = preparation_path(root, attempt)
    config = configuration(root)
    db, market, rotate = layout(root)
    original = source(root, db, prev)
    path.parent.mkdir(exist_ok=True)
    require(path.parent.resolve(strict=True) == path.parent, "redirected backups directory")
    with ExitStack() as locks:
        lock_dependencies(locks, db, market, rotate)
        require_absent(path)
        require_absent(final_path)
        require(sum(1 for _ in path.parent.glob("pre-release-*.db")) < int(keep),
                "retention would remove a historical recovery point")
        headroom(db, path.parent, remaining=2)
        schema = migration_rows(db, expected, live=True)
        manifests = manifest_ids(market)
        as_of = datetime.now(timezone.utc)
        dest = str(MOUNT / "backups" / path.name)
        # Compare times on the same filesystem, not across SSH clocks.
        with tempfile.TemporaryFile(dir=path.parent) as marker:
            start = os.fstat(marker.fileno()).st_mtime_ns
            output = run("docker", "exec", original["container_id"], "qsuited", "storage", "backup",
                         "--config", CONFIG, "--dest", dest)
        require(output == f"Backup: {dest}", "missing backup completion for requested destination")
        identity = isolated_db(path)
        require(identity[3] >= start and identity[:2] != [original["db_dev"], original["db_ino"]], "stale or aliased backup")
        require(migration_rows(path, expected) == schema, "backup does not match live migration history")
        completed = datetime.now(timezone.utc)
        sha = digest(path)
        doc = dict(role="preparation", preparation_id=None, preparation_sha256=None, attempt=attempt, release_id=release_id, prev_sha=prev, target_sha=target, path=str(path),
                   sha256=sha, file=identity, source=original, schema=expected, config=config, db_id=identifier(str(db)),
                   manifests=manifests, as_of=as_of.isoformat(), completed_at=completed.isoformat())
        doc["objects"] = verify_data(root, db, market, doc, path)
        require(source(root, db, prev) == original, "source changed during backup")
        headroom(db, path, remaining=1)
        return doc


def check_receipt(doc, root, prev, target):
    path = snapshot_path(root, prev, target)
    if doc["role"] == "preparation":
        path = preparation_path(root, doc["attempt"])
    else:
        pre = doc["preparation"]
        require(doc["role"] == "final" and pre["role"] == "preparation"
                and doc["preparation_id"] == snapshot_id(pre) and doc["preparation_sha256"] == pre["sha256"]
                and all(doc[k] == pre[k] for k in ("attempt", "release_id", "source", "prev_sha", "target_sha",
                                                  "schema", "db_id", "config", "stopped_files")),
                "unbound final snapshot")
        check_receipt(pre, root, prev, target)
    require(doc["path"] == str(path) and doc["prev_sha"] == prev and doc["target_sha"] == target,
            "receipt does not match this migration")
    require(re.fullmatch("[0-9a-f]{32}", doc["attempt"]) and re.fullmatch("[0-9a-f]{64}", doc["sha256"]),
            "invalid migration receipt")
    return path


def read_history(root):
    ledger = root / "release-history.jsonl"
    if not exists(ledger):
        return []
    regular(ledger, unique=True)
    raw = ledger.read_bytes()
    require(not raw or raw.endswith(b"\n"), "incomplete release history")
    entries = [json.loads(line) for line in raw.splitlines() if line.strip()]
    require(all(isinstance(e, dict) for e in entries), "malformed release history")
    return entries


def history_snapshot(root, prev, target):
    doc, _ = selected_snapshot(read_history(root), prev, target)
    require(doc["role"] == "final", "only the final snapshot is eligible for rollback")
    check_receipt(doc, root, prev, target)
    return doc


def record(root, doc):
    path = root / "release-history.jsonl"
    with path.open("ab") as ledger:
        fcntl.flock(ledger, fcntl.LOCK_EX | fcntl.LOCK_NB)
        record = {"migration_snapshot": doc}
        selected_snapshot(read_history(root) + [record], doc["prev_sha"], doc["target_sha"], preparing=True)
        ledger.write(json.dumps(record, separators=(",", ":")).encode() + b"\n")
        ledger.flush()
        os.fsync(ledger.fileno())
        parent = os.open(path.parent, os.O_DIRECTORY | os.O_RDONLY)
        try:
            os.fsync(parent)
        finally:
            os.close(parent)
        require(read_history(root)[-1] == record, "failed to persist migration snapshot")


def verify_data(root, db, market, doc, candidate):
    backup = check_receipt(doc, root, doc["prev_sha"], doc["target_sha"])
    require(identifier(str(db)) == doc["db_id"] and configuration(root) == doc["config"], "wrong migration configuration")
    require(isolated_db(backup) == doc["file"], "snapshot changed")
    require(stat.S_IMODE(regular(backup).st_mode) == 0o600, "unexpected private backup permissions")
    image = old_image(doc["prev_sha"])
    require(image == doc["source"]["image_id"], "baseline image changed")
    migration_rows(candidate, doc["schema"])
    storage_check(root, candidate, image, db)
    manifests, objects = check_extra_dependencies(db.parent.parent, market, candidate,
                                                datetime.fromisoformat(doc["as_of"]), image, root)
    require(manifests == doc["manifests"] == manifest_ids(market), "market generation changed")
    require(objects == doc.get("objects", objects), "recovery dependencies changed")
    require(isolated_db(backup) == doc["file"] and configuration(root) == doc["config"],
            "backup or config changed during verification")
    return objects


def assert_instance(instance, *, running):
    fmt = '[{{json .Id}},{{json .Image}},{{json .State}},{{json .RestartCount}}]'
    cid, image, state, restarts = json.loads(run("docker", "inspect", "--format", fmt, "qsuited"))
    require((cid, image, state["StartedAt"], restarts) ==
            (instance["container_id"], instance["image_id"], instance["started_at"], instance["restart_count"]),
            "container identity or restart count changed")
    require(state["Running"] is running and not state["OOMKilled"] and not state["Restarting"]
            and not state["Paused"] and not state["Dead"] and not state["Error"]
            and state["Status"] == ("running" if running else "exited")
            and (running or (state["ExitCode"] == 0 and state["Pid"] == 0)), "unclean qsuited state or exit")


def instance_lock(locks, db):
    path = db.parent.parent / "qsuited.lock"
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    locks.callback(os.close, fd)
    require(os.path.samestat(os.fstat(fd), regular(path, unique=True)), "invalid qsuited.lock")
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)


def check_delta(root, db, doc, *, online, migrating=False):
    backup = Path(doc["path"])
    require(isolated_db(backup) == doc["file"], "snapshot replaced")
    for suffix in ("-wal", "-shm", "-journal"):
        path = Path(str(db) + suffix)
        if exists(path):
            regular(path, unique=True)
    script = DELTA + """
import sys
check_no_delta(Path(sys.argv[1]), Path(sys.argv[2]), online=sys.argv[3] == '1', migrating=sys.argv[4] == '1')
print("match")
"""
    result = run("docker", "run", "--rm", "--network", "none", "--read-only", "-v", f"{root}:{MOUNT}:ro",
                 "--entrypoint", "python3", doc["source"]["image_id"], "-c", script,
                 str(MOUNT / db.relative_to(root)), str(MOUNT / backup.relative_to(root)), str(int(online)), str(int(migrating)))
    require(result == "match", "missing WAL comparison receipt")


def check_files(root, db, market, doc):
    require(configuration(root) == doc["config"] and identifier(str(db)) == doc["db_id"], "configuration changed")
    require(isolated_db(Path(doc["path"])) == doc["file"], "snapshot changed")
    require(manifest_ids(market) == doc["manifests"], "market snapshot changed")
    headroom(db, Path(doc["path"]))


def stop_baseline(root, doc):
    prev = doc["prev_sha"]
    db, market, rotate = layout(root)
    selected_snapshot(read_history(root) + [{"migration_snapshot": doc}], prev, doc["target_sha"], preparing=True)
    with ExitStack() as locks:
        lock_dependencies(locks, db, market, rotate)
        check_files(root, db, market, doc)
        require_absent(snapshot_path(root, prev, doc["target_sha"]))
        headroom(db, Path(doc["path"]), remaining=1)
        require(source(root, db, prev) == doc["source"], "baseline changed before stop")
        assert_instance(doc["source"], running=True)
    # Do not hold maintenance locks across shutdown: the old process drains
    # in-flight maintenance before closing HTTP.
    run("docker", "compose", "-f", "docker-compose.yml", "stop", "qsuited", cwd=root)
    assert_instance(doc["source"], running=False)
    with ExitStack() as locks:
        instance_lock(locks, db)
        lock_dependencies(locks, db, market, rotate)
        check_files(root, db, market, doc)
        stopped = seal_generation(db)
        require(stopped["files"][0][:2] == [doc["source"]["db_dev"], doc["source"]["db_ino"]],
                "database replaced during shutdown")
        return stopped


def generation(db):
    files = []
    for suffix in ("", "-wal", "-shm"):
        path = Path(str(db) + suffix)
        if suffix and not exists(path):
            files.append(None)
        else:
            st = regular(path, unique=True)
            files.append([st.st_dev, st.st_ino, st.st_size, st.st_ctime_ns])
    return files


def before_switch(root, prev, target, encoded, *, start=False):
    doc = json.loads(base64.b64decode(encoded, validate=True))
    check_receipt(doc, root, prev, target)
    db, market, rotate = layout(root)
    with ExitStack() as locks:
        instance_lock(locks, db)
        lock_dependencies(locks, db, market, rotate)
        assert_instance(doc["source"], running=False)
        check_files(root, db, market, doc)
        require(doc["role"] == "final" and generation(db) == doc["stopped_files"]["files"],
                "missing final snapshot or changed stopped generation")
        pre = doc["preparation"]
        require(isolated_db(Path(pre["path"])) == pre["file"], "preparation snapshot lost")
        require(digest(Path(doc["path"])) == doc["sha256"], "final snapshot digest changed")
        verify_data(root, db, market, doc, Path(doc["path"]))
        require(generation(db) == doc["stopped_files"]["files"], "stopped generation changed before cutover")
        assert_instance(doc["source"], running=False)
        if start:
            require(read_history(root)[-1] == {"migration_snapshot": doc}, "migration receipt changed before start")
        else:
            record(root, doc)
        print("SNAPSHOT_VERIFIED:" + doc["attempt"])


def rollback_context(root, prev, target, live, expected, ledger_sha, rid):
    doc = history_snapshot(root, prev, target)
    db, market, rotate = layout(root)
    require(live == db and expected == doc["sha256"], "backup digest or configured database mismatch")
    with ExitStack() as locks:
        lock_dependencies(locks, db, market, rotate)
        verify_data(root, db, market, doc, Path(doc["path"]))
        current = source(root, db, target)
        assert_instance(current, running=True)
        headroom(db, Path(doc["path"]))
    return dict(doc=doc, instance=current, ledger_sha=ledger_sha, rid=rid)


def rollback_guard(root, stage, context):
    doc = context["doc"]
    instance = context["instance"]
    db, market, rotate = layout(root)
    path = check_receipt(doc, root, doc["prev_sha"], doc["target_sha"])
    require(history_snapshot(root, doc["prev_sha"], doc["target_sha"]) == doc and
            digest(root / "release-history.jsonl") == context["ledger_sha"], "migration history changed")
    online = stage == "before-stop"
    restored = stage in ("before-start", "after-restore")
    assert_instance(instance, running=online)
    with ExitStack() as locks:
        if not online:
            instance_lock(locks, db)
        lock_dependencies(locks, db, market, rotate)
        require(old_image(doc["target_sha"]) == instance["image_id"], "target image changed")
        if not restored:
            st = regular(db, unique=True)
            require((st.st_dev, st.st_ino) == (instance["db_dev"], instance["db_ino"]),
                    "current database replaced")
            check_files(root, db, market, doc)
            if not online:
                seal_generation(db)
        if online:
            require(source(root, db, doc["target_sha"]) == instance, "wrong running release before rollback")
            check_delta(root, db, doc, online=True, migrating=True)
        elif stage == "before-restore":
            require(digest(path) == doc["sha256"], "backup digest changed before restore")
            verify_data(root, db, market, doc, path)
        elif restored:
            before = isolated_db(db)
            require(digest(path) == doc["sha256"] == digest(db), "restored database digest mismatch")
            verify_data(root, db, market, doc, db)
            require(before == isolated_db(db), "restored file changed before start")
            evidence = path.parent / ("rolled-back-" + context["rid"]) / db.name
            st = regular(evidence, unique=True)
            require((st.st_dev, st.st_ino) == (instance["db_dev"], instance["db_ino"]),
                    "restore evidence does not belong to the stopped generation")
            check_delta(root, evidence, doc, online=False, migrating=True)
        else:
            require(stage == "stopped", "unknown rollback stage")
        assert_instance(instance, running=online)


def manual_context(root, prev, target, rid):
    require(re.fullmatch("[A-Za-z0-9][A-Za-z0-9._-]{0,127}", rid) and ".." not in rid,
            "specify the verified restore evidence --release-id")
    doc = history_snapshot(root, prev, target)
    db, _, _ = layout(root)
    evidence = Path(doc["path"]).parent / ("rolled-back-" + rid) / db.name
    st = regular(evidence, unique=True)
    cid, image, state, restarts = json.loads(run("docker", "inspect", "--format",
        '[{{json .Id}},{{json .Image}},{{json .State}},{{json .RestartCount}}]', "qsuited"))
    require(restarts == 0 and image == old_image(target), "invalid restored-from container")
    instance = dict(container_id=cid, image_id=image, started_at=state["StartedAt"], restart_count=0,
                    db_dev=st.st_dev, db_ino=st.st_ino)
    context = dict(doc=doc, instance=instance, ledger_sha=digest(root / "release-history.jsonl"), rid=rid)
    rollback_guard(root, "before-start", context)
    return context


def main():
    action, *args = sys.argv[1:]
    if action == "bundle":
        print(bundle() + "\nrun_main()")
        return
    if action == "versions":
        print(versions(*args))
        return
    if action == "check-reply":
        attempt, dest, prev, target = args
        raw = sys.stdin.buffer.read()
        doc = json.loads(raw)
        check_receipt(doc, Path(dest).parent.parent, prev, target)
        require(doc["attempt"] == attempt and doc["path"] == dest, "wrong backup attempt")
        print(base64.b64encode(raw).decode("ascii"))
        return
    root = Path(args.pop(0))
    if args and args[-1] == "@":
        args[-1] = globals()["ENCODED_CONTEXT"]
    if action == "inherit":
        prev, target, keep = args
        doc = history_snapshot(root, prev, target)
        require(sum(1 for _ in (root / "backups").glob("pre-release-*.db")) <= int(keep),
                "retention would remove a historical recovery point")
        rollback_context(root, prev, target, layout(root)[0], digest(Path(doc["path"])), "", "")
        print("inherited")
    elif action == "rollback":
        stage, payload = args
        ctx = json.loads(base64.b64decode(payload, validate=True))
        rollback_guard(root, stage, ctx)
        print("guard-ok:" + stage)
    elif action == "manual":
        print(json.dumps(manual_context(root, *args)))
    elif action == "empty":
        check_empty(root)
        print("empty")
    elif action in ("before-switch", "before-up"):
        before_switch(root, *args, start=action == "before-up")
    elif action == "create":
        print(json.dumps(create(root, *args), separators=(",", ":")))
    elif action in ("stop", "finalize"):
        prev, target, encoded = args
        doc = json.loads(base64.b64decode(encoded, validate=True))
        check_receipt(doc, root, prev, target)
        if action == "stop":
            doc["stopped_files"] = stop_baseline(root, doc)
        else:
            doc = finalize(root, doc)
        print(json.dumps(doc, separators=(",", ":")))
    else:
        raise ValueError("invalid backup operation")


def run_main():
    try:
        main()
    except subprocess.CalledProcessError as exc:
        detail = ""
        if exc.stderr:
            match = re.search(r"post-backup changes in ([a-z0-9_]+)|unverified migration history", exc.stderr)
            if match:
                detail = " " + match.group()
        sys.exit(f"Migration command failed: {exc.cmd[0]} {exc.cmd[1]} (exit {exc.returncode}){detail}")
    except (TypeError, ValueError, KeyError, IndexError, OSError, sqlite3.Error) as exc:
        detail = str(exc) if type(exc) is ValueError and "/" not in str(exc) else type(exc).__name__
        sys.exit(f"Migration snapshot gate failed at {sys.argv[1]}: {detail}")


if __name__ == "__main__":
    run_main()
