"""Read the stopped generation through a read-only bind before the first restore write."""

import hashlib
import json
import os
import sqlite3
from contextlib import closing
from itertools import zip_longest
from pathlib import Path

# jobs v27 restores a trigger, without changing any existing business rows.
# A new migration that transforms rows needs its own lossless comparison.
JOBS_27 = ("jobs", 27, "restore_mining_stats",
           "635403ef58a26810a152741f686d1ef6d4503b80d7f223f380614b7971cb068b")


def _history(conn):
    return conn.execute(
        "SELECT namespace,version,name,checksum_sha256,applied_at "
        "FROM schema_migrations ORDER BY namespace,version"
    ).fetchall()


def _tables(conn):
    return dict(conn.execute("SELECT name,sql FROM sqlite_schema WHERE type='table'"))


def _check_rows(left, right, table):
    # No ORDER BY spool or lossy aggregates. VACUUM INTO may renumber implicit
    # rowids, so compare the stored columns in table order, including the types.
    sql = 'SELECT * FROM "' + table.replace('"', '""') + '" NOT INDEXED'
    for a, b in zip_longest(left.execute(sql), right.execute(sql)):
        if a != b or any(type(x) is not type(y) for x, y in zip(a, b, strict=True)):
            raise ValueError(f"post-backup changes in {table}, preserve the current database and WAL")


def check_no_delta(db: Path, snapshot: Path, *, online=False, migrating=True, target_checksums=None):
    """Use a single connection across short scans. Any intervening commit invalidates the result."""
    original = db.stat()
    wal, shm, journal = (Path(str(db) + suffix) for suffix in ("-wal", "-shm", "-journal"))
    if wal.exists() != shm.exists() or journal.exists():
        raise ValueError("incomplete WAL/SHM or pending journal, preserve the original generation")
    def generation():
        return [(st.st_dev, st.st_ino, st.st_size, st.st_ctime_ns)
                for path in (db, wal, shm) if path.exists() for st in (path.stat(),)]

    initial = generation()
    uri = db.as_uri() + "?mode=ro" + ("" if online or wal.exists() else "&immutable=1")
    with closing(sqlite3.connect(uri, uri=True)) as live, closing(
        sqlite3.connect(snapshot.as_uri() + "?mode=ro&immutable=1", uri=True)
    ) as saved:
        def version():
            return live.execute("PRAGMA data_version").fetchone()

        if not online:
            # A read-only mount may rebuild its private WAL index each time
            # a transaction opens. Keep one view of the stopped generation.
            live.execute("BEGIN")
        start = version()
        if not online and (live.execute("PRAGMA quick_check").fetchall() != [("ok",)]
                           or live.execute("PRAGMA foreign_key_check").fetchone()):
            raise ValueError("cannot verify the stopped database and WAL")
        before, after = _history(saved), _history(live)
        if after != before:
            extra = [r for r in after if r not in before]
            applied = [(ns, v, sha) for ns, v, _, sha, _ in after]
            checksum = hashlib.sha256(json.dumps(applied, separators=(",", ":")).encode()).hexdigest()
            if (not migrating or checksum != target_checksums or len(extra) != 1 or extra[0][:4] != JOBS_27
                    or [r for r in after if r != extra[0]] != before
                    or not any(r[:2] == ("jobs", 26) for r in before)
                    or not live.execute("SELECT 1 FROM sqlite_schema WHERE type='trigger' AND name='mining_stats' "
                                        "AND tbl_name='mining_round_metrics'").fetchone()):
                raise ValueError("unverified migration history in the stopped database and WAL")
        tables = _tables(saved)
        if _tables(live) != tables:
            raise ValueError("table definitions changed, cannot prove lossless restore")
        for table in tables:
            if table != "schema_migrations":
                _check_rows(live, saved, table)
                if version() != start:
                    raise ValueError("database committed during release verification")
        if not online and initial != generation():
            raise ValueError("stopped database or WAL changed during verification")
        if not os.path.samestat(original, db.stat()) or version() != start:
            raise ValueError("database replaced or committed during release verification")
