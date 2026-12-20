"""Validate non-secret install inputs before writing any files."""

import ipaddress
import re
import tomllib
import uuid
from pathlib import Path
from urllib.parse import urlsplit

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
MAX_RD = 8
BASE_ROLES = ("qa", "sre", "release")
ROLES = ("rd", "rd2", *BASE_ROLES)
REQUIRED_THREADS = {"rd", *BASE_ROLES, "alerts"}
THREADS = set(ROLES) | {"alerts"}


def is_rd_role(role):
    return role == "rd" or bool(re.fullmatch(r"rd[2-8]", role))


def rd_roles(threads):
    return tuple(
        r for r in ("rd", *(f"rd{i}" for i in range(2, MAX_RD + 1))) if r in threads
    )


def secondary_rd_roles(threads):
    return tuple(r for r in rd_roles(threads) if r != "rd")


def roles_of(threads):
    return (*rd_roles(threads), *BASE_ROLES)


def skill_for(role):
    if role == "release":
        return "qsuite-release-manager"
    return "qsuite-issue-" + ("rd" if is_rd_role(role) else role)


def validate_threads(threads, *, live=False):
    if not isinstance(threads, dict):
        raise ValueError("threads must be a mapping")
    keys = set(threads)
    extras = keys - REQUIRED_THREADS
    if not REQUIRED_THREADS <= keys or not all(
        re.fullmatch(r"rd[2-8]", k) for k in extras
    ):
        raise ValueError(
            "expected rd, qa, sre, release, alerts and optional contiguous rd2..rd8"
        )
    nums = sorted(int(k[2:]) for k in extras)
    if nums != list(range(2, 2 + len(nums))):
        raise ValueError("numbered RD roles must be contiguous starting at rd2")
    for role, tid in threads.items():
        if (
            not isinstance(tid, str)
            or str(uuid.UUID(tid)) != tid
            or uuid.UUID(tid).int == 0
        ):
            raise ValueError(f"invalid UUID for {role}")
        if live and tid.startswith("00000000-"):
            raise ValueError("replace all example thread bindings")
    if len(set(threads.values())) != len(threads):
        raise ValueError("each role and the alert inbox require distinct threads")
PATHS = (
    "home",
    "project",
    "release_home",
    "reconcile_env",
    "production_home",
    "production_dir",
    "gh",
)
USERS = ("user", "release_user", "production_user")
ADDRESS = ("production_host", "source_ip")
FIELDS = {
    *PATHS,
    *USERS,
    *ADDRESS,
    "repo",
    "proxy",
    "threads",
    "uid",
    "interval_seconds",
    "approval_timeout_seconds",
}


def validate(cfg, *, live=False):
    if set(cfg) != FIELDS:
        raise ValueError(
            "config fields differ from config.example.toml (never include credentials)"
        )
    for k in FIELDS - {
        "threads",
        "uid",
        "interval_seconds",
        "approval_timeout_seconds",
    }:
        if not isinstance(cfg[k], str):
            raise TypeError(f"expected a string for {k}")
    for k in USERS:
        if not re.fullmatch(r"[a-z_][a-z0-9_-]{0,30}", cfg[k]) or cfg[k] == "root":
            raise ValueError(f"invalid unprivileged account: {k}")
    if cfg["user"] == cfg["release_user"]:
        raise ValueError("release and developer accounts must be distinct")
    for k in PATHS:
        value = cfg[k]
        if not re.fullmatch(r"(?:/[A-Za-z0-9_.-]+){2,}", value) or {
            "..",
            ".",
        }.intersection(value.split("/")):
            raise ValueError(f"expected a clean absolute path for {k}")
    release = Path(cfg["release_home"])
    for key in ("home", "project", "reconcile_env"):
        other = Path(cfg[key])
        if other.is_relative_to(release) or release.is_relative_to(other):
            raise ValueError(f"release_home overlaps {key}")
    if cfg["gh"] not in ("/usr/local/bin/gh", "/usr/bin/gh"):
        raise ValueError("use a system-installed GitHub CLI")
    if cfg["production_dir"] != "/data/qsuite" or cfg["repo"] != "yizhenfei/qsuite":
        raise ValueError(
            "repository and deployment destination must match release_manager.py"
        )
    for key in ADDRESS:
        addr = ipaddress.IPv4Address(cfg[key])
        if (
            addr.is_unspecified
            or addr.is_loopback
            or addr.is_multicast
            or addr.is_link_local
        ):
            raise ValueError(f"invalid address for {key}")
        if live and any(
            addr in ipaddress.IPv4Network(cidr)
            for cidr in ("192.0.2.0/24", "198.51.100.0/24", "203.0.113.0/24")
        ):
            raise ValueError(f"replace the documentation address in {key}")
    if cfg["source_ip"] == cfg["production_host"]:
        raise ValueError("use separate development and production hosts")
    if cfg["proxy"]:
        parsed = urlsplit(cfg["proxy"])
        if (
            not re.fullmatch(
                r"http://(?:localhost|127\.0\.0\.1):[0-9]{1,5}", cfg["proxy"]
            )
            or not parsed.port
        ):
            raise ValueError("expected a loopback HTTP proxy without credentials")
    for key, low, high in (
        ("uid", 1, 2**31 - 1),
        ("interval_seconds", 30, 86400),
        ("approval_timeout_seconds", 30, 86400),
    ):
        if type(cfg[key]) is not int or not low <= cfg[key] <= high:
            raise ValueError(f"invalid {key}")
    validate_threads(cfg["threads"], live=live)
    return cfg


def read_config(path, *, live):
    with path.open("rb") as stream:
        return validate(tomllib.load(stream), live=live)


def prompts(root=ROOT, roles=None):
    result = {}
    for role in ROLES if roles is None else roles:
        skill = skill_for(role)
        folder = root / ".agents/skills" / skill
        parts = (folder / "heartbeat.md").read_text().strip().split("\n\n")
        if (
            not (folder / "SKILL.md").is_file()
            or len(parts) != 2
            or not parts[1].strip()
            or "$" + skill not in parts[1]
            or len(parts[1].encode()) > 48000
        ):
            raise ValueError(f"review changed heartbeat template: {skill}")
        result[role] = parts[1].strip()
    return result
