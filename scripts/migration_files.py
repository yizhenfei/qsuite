"""Read stopped SQLite files without opening the database or rebuilding its WAL index."""

import hashlib
import os
import re
import stat
from pathlib import Path

SUFFIXES = ("", "-wal", "-shm")


def generation(db):
    if os.path.lexists(str(db) + "-journal"):
        raise ValueError("unexpected rollback journal")
    files = []
    for suffix in SUFFIXES:
        path = Path(str(db) + suffix)
        try:
            st = path.lstat()
        except FileNotFoundError:
            if not suffix:
                raise
            files.append(None)
            continue
        if not stat.S_ISREG(st.st_mode) or st.st_nlink != 1 or path.resolve(strict=True) != path:
            raise ValueError("unsafe stopped generation")
        files.append([st.st_dev, st.st_ino, st.st_size, st.st_ctime_ns])
    if (files[1] is None) != (files[2] is None):
        raise ValueError("incomplete WAL/SHM generation")
    return files


def raw_files(db):
    files = generation(db)
    sealed = []
    for suffix, entry in zip(SUFFIXES, files, strict=True):
        if entry is None:
            sealed.append(None)
            continue
        with Path(str(db) + suffix).open("rb") as stream:
            st = os.fstat(stream.fileno())
            if entry != [st.st_dev, st.st_ino, st.st_size, st.st_ctime_ns]:
                raise ValueError("stopped file replaced during sealing")
            sealed.append([*entry, hashlib.file_digest(stream, "sha256").hexdigest()])
    if generation(db) != files:
        raise ValueError("stopped generation changed during sealing")
    return sealed


def validate_files(files, instance):
    if (not isinstance(files, list) or len(files) != 3 or files[0] is None
            or (files[1] is None) != (files[2] is None)):
        raise ValueError("incomplete stopped file list")
    for entry in files:
        if entry is not None and (not isinstance(entry, list) or len(entry) != 5
                                  or any(type(n) is not int or n < 0 for n in entry[:4])
                                  or not re.fullmatch("[0-9a-f]{64}", entry[4])):
            raise ValueError("invalid stopped file receipt")
    if files[0][:2] != [instance["db_dev"], instance["db_ino"]] or not files[0][2]:
        raise ValueError("stopped files do not belong to the running database")


def check_moved(stopped, archived):
    # A same-volume rename changes ctime. Only this transition can rebind it.
    for src, dst in zip(stopped, archived, strict=True):
        if src is None and dst is None:
            continue
        if src is None or dst is None or src[:3] != dst[:3] or src[4] != dst[4]:
            raise ValueError("archive differs from stopped generation")


def check_identity(db, files):
    if generation(db) != [f[:4] if f else None for f in files]:
        raise ValueError("stopped file identity changed")
