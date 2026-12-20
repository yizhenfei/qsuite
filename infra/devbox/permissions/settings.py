"""Load only the root-owned installation configuration; no environment overrides."""

import json
import os
import re
import stat
import uuid
from pathlib import Path
from urllib.parse import urlsplit

BASE = Path(__file__).resolve().parent.parent
SCRIPT_ROOT = BASE / "scripts"
MAX_RD = 8
REQUIRED_THREADS = {"rd", "qa", "sre", "release", "alerts"}


def rd_roles(threads):
    return tuple(
        r for r in ("rd", *(f"rd{i}" for i in range(2, MAX_RD + 1))) if r in threads
    )


def validate_threads(threads):
    if not isinstance(threads, dict):
        raise ValueError("invalid role bindings")
    keys = set(threads)
    extras = keys - REQUIRED_THREADS
    if not REQUIRED_THREADS <= keys or not all(
        re.fullmatch(r"rd[2-8]", k) for k in extras
    ):
        raise ValueError("invalid role bindings")
    nums = sorted(int(k[2:]) for k in extras)
    if nums != list(range(2, 2 + len(nums))):
        raise ValueError("numbered RD roles must be contiguous starting at rd2")
    if len(set(threads.values())) != len(threads):
        raise ValueError("duplicate role bindings")
    for tid in threads.values():
        if str(uuid.UUID(tid)) != tid:
            raise ValueError("invalid thread binding")


def trusted_json(path):
    if path.resolve() != path:
        raise ValueError("linked configuration")
    for parent in (path, *path.parents):
        mode = parent.stat()
        if mode.st_uid != 0 or mode.st_mode & 0o022:
            raise ValueError(
                "configuration must be root owned and not writable by others"
            )
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW), "rb") as stream:
        mode = os.fstat(stream.fileno())
        if not stat.S_ISREG(mode.st_mode) or mode.st_size > 100000:
            raise ValueError("invalid configuration file")
        return json.load(stream)


def validate(config):
    for key in ("home", "project", "reconcile_env", "gh"):
        path = Path(config[key])
        if not path.is_absolute() or path != path.resolve():
            raise ValueError("invalid absolute path: " + key)
    if not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", config["repo"]):
        raise ValueError("invalid repository")
    if type(config["uid"]) is not int or config["uid"] <= 0:
        raise ValueError("invalid invoking uid")
    if not re.fullmatch(r"[a-z_][a-z0-9_-]*", config["user"]):
        raise ValueError("invalid user")
    gh = Path(config["gh"])
    for entry in (gh, *gh.parents):
        mode = entry.stat()
        if mode.st_uid != 0 or mode.st_mode & 0o022:
            raise ValueError("GitHub CLI must be root controlled")
    validate_threads(config["threads"])
    if config["proxy"]:
        url = urlsplit(config["proxy"])
        if (
            url.scheme != "http"
            or not url.hostname
            or url.username
            or url.password
            or url.path not in ("", "/")
            or url.query
            or url.fragment
        ):
            raise ValueError("invalid proxy")
    return config


CONFIG = validate(trusted_json(BASE / "devbox.json"))
PINS = trusted_json(BASE / "script-sha256.json")
if not all(
    Path(k).name == k and re.fullmatch(r"[0-9a-f]{64}", v) for k, v in PINS.items()
):
    raise ValueError("invalid script hashes")

BUILD_PINS = trusted_json(BASE / "build-input-sha256.json")

if set(BUILD_PINS) != {
    "Cargo.lock",
    "Cargo.toml",
    "web/package.json",
    "web/package-lock.json",
    "tools/jq_reconcile/requirements.txt",
} or not all(re.fullmatch(r"[0-9a-f]{64}", value) for value in BUILD_PINS.values()):
    raise ValueError("invalid approved build input hashes")
