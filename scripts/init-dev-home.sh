#!/usr/bin/env bash
set -euo pipefail

for python in python3 python3.15 python3.14 python3.13 python3.12 python3.11; do
    if "$python" -c 'import tomllib' >/dev/null 2>&1; then
        exec "$python" - "$@" <<'PY'
import argparse
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import re
import shutil
import signal
import sqlite3
import stat
import subprocess
import sys
import tempfile
import tomllib


def socket_addr(value):
    match = re.fullmatch(r"(\[[^\]]+\]|[^:]+):([0-9]+)", value)
    if match:
        host, port = match.groups()
        bracketed = host.startswith("[")
        try:
            address = ipaddress.ip_address(host[1:-1] if bracketed else host)
            if (address.version == 6) == bracketed and int(port) <= 65535:
                return value
        except ValueError:
            pass
    raise argparse.ArgumentTypeError("expected an IP address and port, e.g. 127.0.0.1:7879")


def arguments():
    parser = argparse.ArgumentParser(prog="scripts/init-dev-home.sh", allow_abbrev=False)
    parser.add_argument("--source-config", type=Path, metavar="PATH")
    parser.add_argument("--dir", type=Path, metavar="PATH")
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--writable-market", action="store_true")
    modes.add_argument("--empty-market", action="store_true")
    parser.add_argument("--with-raw", action="store_true")
    parser.add_argument("--empty-db", action="store_true")
    parser.add_argument("--bind", type=socket_addr, metavar="ADDR", default="127.0.0.1:7879")
    args = parser.parse_args()
    if args.with_raw and not args.writable_market:
        parser.error("--with-raw requires --writable-market")
    return args


def production_layout(args):
    source = args.source_config
    if source is None:
        config_dir = Path.home() / ".config/qsuite"
        source = next(
            (path for path in (config_dir / "prod.toml", config_dir / "qsuited.toml")
             if os.path.lexists(path)),
            None,
        )
        if source is None:
            if args.empty_market and args.empty_db:
                return None, None, None, (), None
            raise ValueError(f"no production config in {config_dir}; use --source-config")
    source = source.absolute()
    if not source.is_file():
        raise ValueError(f"production config is not a regular file: {source}")
    with source.open("rb") as file:
        config = tomllib.load(file)
    paths = config.get("paths")
    if not isinstance(paths, dict):
        raise ValueError(f"{source} requires [paths].home_dir")

    def resolve_path(key, default=None):
        value = paths.get(key, default)
        if not isinstance(value, (Path, str)) or not value or "\0" in str(value):
            raise ValueError(f"{source} requires a valid [paths].{key}")
        return (source.parent / value).resolve()

    home = resolve_path("home_dir")
    market = resolve_path("market_dir", home / "market")
    lightgbm_lib = None
    lightgbm = config.get("lightgbm")
    if isinstance(lightgbm, dict) and lightgbm.get("library_path") is not None:
        raw_lib = lightgbm["library_path"]
        if not isinstance(raw_lib, str) or not raw_lib or "\0" in raw_lib:
            raise ValueError(f"{source} requires a valid [lightgbm].library_path")
        lightgbm_lib = (source.parent / raw_lib).resolve()
    protected = (
        source.resolve(), home, market,
        resolve_path("log_dir", home / "logs"),
        resolve_path("cache_dir", home / "cache"),
        resolve_path("backup_dir", home / "backups"),
    )
    return source, home, market, protected, lightgbm_lib


def at_or_below(path, parent):
    if path.is_relative_to(parent):
        return True
    return parent.exists() and any(
        ancestor.exists() and ancestor.samefile(parent)
        for ancestor in (path, *path.parents)
    )


def enable_directory_access(root):
    root.chmod(root.stat().st_mode | stat.S_IRWXU)
    for directory, children, _ in os.walk(root):
        for name in children:
            child = Path(directory) / name
            if not child.is_symlink():
                child.chmod(child.stat().st_mode | stat.S_IRWXU)


def remove_copy(path):
    if path.is_dir() and not path.is_symlink():
        enable_directory_access(path)
        shutil.rmtree(path)
    else:
        path.unlink(missing_ok=True)


def copy_market(source, target, with_raw):
    names = ["manifest.json", "data", "patches"]
    if with_raw:
        names += ["raw", ".cache"]
    optimized = ["--reflink=auto"] if sys.platform == "linux" else ["-c"]
    for name in names:
        item = source / name
        if not os.path.lexists(item):
            if name in ("manifest.json", "data"):
                raise ValueError(f"production market entry is missing: {item}")
            continue
        item = item.resolve(strict=True)
        directory = name != "manifest.json"
        if (directory and not item.is_dir()) or (not directory and not item.is_file()):
            raise ValueError(f"unexpected market entry type: {source / name}")
        dest = target / name
        if subprocess.run(["cp", "-a", *optimized, item, dest], stderr=subprocess.PIPE).returncode:
            remove_copy(dest)
            subprocess.run(["cp", "-a", item, dest], check=True)

    enable_directory_access(target)
    for directory, children, files in os.walk(target):
        for name in children + files:
            entry = Path(directory) / name
            if entry.is_symlink():
                if not entry.resolve().is_relative_to(target):
                    raise ValueError(f"market symlink would point outside the sandbox: {entry.relative_to(target)}")
            elif entry.is_file():
                entry.chmod(entry.stat().st_mode | stat.S_IWUSR)


def copy_blobs(prod_home, target_blobs):
    copy_directory_tree(prod_home / "blobs", target_blobs, target_blobs.parent, "blob")


def copy_directory_tree(source_dir, target_dir, sandbox_root, label):
    source = source_dir.resolve(strict=True)
    optimized = ["--reflink=auto"] if sys.platform == "linux" else ["-c"]
    if subprocess.run(["cp", "-a", *optimized, source, target_dir], stderr=subprocess.PIPE).returncode:
        remove_copy(target_dir)
        subprocess.run(["cp", "-a", source, target_dir], check=True)
    enable_directory_access(target_dir)
    for directory, children, files in os.walk(target_dir):
        for name in children + files:
            entry = Path(directory) / name
            if entry.is_symlink() and not entry.resolve().is_relative_to(sandbox_root):
                raise ValueError(f"{label} symlink would point outside the sandbox: {entry}")


def verify_referenced_artifacts(db_path, target):
    uri = db_path.resolve().as_uri() + "?mode=ro"
    blobs_root = target / "blobs"
    missing = []
    with sqlite3.connect(uri, uri=True) as conn:
        def has_column(table, column):
            rows = conn.execute(f"PRAGMA table_info({table})").fetchall()
            return any(row[1] == column for row in rows)

        for table, column, kind in (
            ("factor_lgbm_specs", "model_blob_sha256", "model"),
            ("factor_gru_specs", "model_blob_sha256", "model"),
            ("factor_fingerprints", "blob_sha256", "fingerprint"),
        ):
            if not has_column(table, column):
                continue
            for (sha,) in conn.execute(
                f"SELECT DISTINCT {column} FROM {table} WHERE {column} != ''"
            ):
                if not isinstance(sha, str) or len(sha) != 64:
                    missing.append(f"{kind}:{sha}")
                    continue
                blob = blobs_root / sha[:2] / sha
                if not blob.is_file() or hashlib.sha256(blob.read_bytes()).hexdigest() != sha:
                    missing.append(f"{kind}:{sha}")

        if has_column("factor_lgbm_specs", "model_artifacts_json"):
            for (raw,) in conn.execute(
                "SELECT model_artifacts_json FROM factor_lgbm_specs WHERE model_artifacts_json != ''"
            ):
                for item in json.loads(raw):
                    rel = item.get("rel_path") if isinstance(item, dict) else None
                    if not isinstance(rel, str) or not (target / rel).is_file():
                        missing.append(f"artifact:{rel}")

    if missing:
        preview = ", ".join(missing[:3])
        raise ValueError(
            f"sandbox is missing {len(missing)} database-referenced artifact(s) ({preview})"
        )


def backup_database(source, dest):
    qsuited = None
    if os.environ.get("QSUITE_BIN_DIR"):
        qsuited = shutil.which(str((Path(os.environ["QSUITE_BIN_DIR"]) / "qsuited").absolute()))
    if qsuited is None:
        qsuited = shutil.which("qsuited")
    if qsuited is None:
        qsuited = shutil.which(str((Path.home() / ".local/bin/qsuited").absolute()))
    if qsuited is None:
        raise ValueError("qsuited is required for database backup; install it or use --empty-db")
    subprocess.run([qsuited, "storage", "backup", "--config", source, "--dest", dest],
                   check=True)
    if not dest.is_file():
        raise ValueError(f"qsuited did not produce the database backup: {dest}")


def toml_string(value):
    return json.dumps(str(value), ensure_ascii=False).replace("\x7f", r"\u007f")


def initialize(args):
    root = Path(subprocess.check_output(
        ["git", "rev-parse", "--show-toplevel"], text=True,
    ).removesuffix("\n")).resolve()
    output_config = root / "qsuited.toml"
    if os.path.lexists(output_config):
        raise ValueError(f"config already exists: {output_config}")

    source, prod_home, prod_market, protected, lightgbm_lib = production_layout(args)
    target = (args.dir or root / ".dev-home").resolve()
    for path in protected:
        if at_or_below(target, path) or at_or_below(path, target):
            raise ValueError(f"development directory overlaps a production path: {path}")
    if prod_market is not None and prod_market.exists() and not prod_market.is_dir():
        raise ValueError(f"production market is not a directory: {prod_market}")

    read_only = not (args.empty_market or args.writable_market)
    market = prod_market if read_only else target / "market"
    content = (
        "[server]\n"
        f"bind = {toml_string(args.bind)}\n\n"
        "[paths]\n"
        f"home_dir = {toml_string(target)}\n"
        f"market_dir = {toml_string(market)}\n"
        f"market_read_only = {str(read_only).lower()}\n"
    )
    if lightgbm_lib is not None:
        content += f"\n[lightgbm]\nlibrary_path = {toml_string(lightgbm_lib)}\n"

    os.umask(0o077)
    target.parent.mkdir(parents=True, exist_ok=True)
    created = False
    try:
        target.mkdir()
        created = True
    except FileExistsError:
        if not target.is_dir() or any(target.iterdir()):
            raise ValueError(f"development directory must be new or empty: {target}") from None
    marker = target / ".qsuite-init"
    reserved = False
    db_created = False
    blobs_created = False
    artifacts_created = False
    market_created = False
    published = False
    try:
        marker.mkdir()
        reserved = True
        if any(entry != marker for entry in target.iterdir()):
            raise ValueError(f"development directory must be empty: {target}")
        db = target / "db"
        db.mkdir()
        db_created = True
        if not read_only:
            market.mkdir()
            market_created = True
            if args.writable_market:
                copy_market(prod_market, market, args.with_raw)
        if not args.empty_db:
            backup_database(source, db / "qsuite.db")
            if prod_home is not None and (prod_home / "blobs").is_dir():
                blobs_created = True
                copy_blobs(prod_home, target / "blobs")
            if prod_home is not None and (prod_home / "artifacts").is_dir():
                artifacts_created = True
                copy_directory_tree(prod_home / "artifacts", target / "artifacts", target, "artifact")
            verify_referenced_artifacts(db / "qsuite.db", target)

        with tempfile.TemporaryDirectory(prefix=".qsuite-config.", dir=root) as stage:
            config = Path(stage) / "qsuited.toml"
            config.write_text(content, encoding="utf-8")
            config.chmod(0o600)
            os.link(config, output_config)
            published = True
    finally:
        if not published:
            if artifacts_created:
                remove_copy(target / "artifacts")
            if blobs_created:
                remove_copy(target / "blobs")
            if market_created:
                remove_copy(market)
            if db_created:
                remove_copy(db)
        if reserved:
            marker.rmdir()
        if created and not published and not any(target.iterdir()):
            target.rmdir()

    print(f"Development home: {target}")
    print(f"Development config: {output_config}")
    if "QSUITE_CONFIG" in os.environ:
        print("Unset QSUITE_CONFIG in your shell to use the worktree config.", file=sys.stderr)


def interrupted(signum, _frame):
    raise SystemExit(128 + signum)


signal.signal(signal.SIGHUP, interrupted)
signal.signal(signal.SIGTERM, interrupted)
try:
    initialize(arguments())
except KeyboardInterrupt:
    sys.exit(130)
except (OSError, RuntimeError, ValueError, subprocess.CalledProcessError) as error:
    sys.exit(f"init-dev-home: {error}")
PY
    fi
done

printf '%s\n' 'init-dev-home: Python 3.11 or newer with tomllib is required.' >&2
exit 1
