"""Reproducible offline layout. Never copy logs, user config, credentials or caches."""

import hashlib
import json
import shutil
import subprocess
import sys
from pathlib import Path

from configuration import HERE, ROOT, is_rd_role, prompts, roles_of

LIB = Path("usr/local/libexec/qsuite-devbox")
RUNTIME = Path(".local/share/heartbeat")
STATE = Path(".local/state/heartbeat")
SCRIPTS = (
    "gh-issue-flow.sh",
    "qa_promotion.py",
    "sre_inspect.py",
    "sre_probe.py",
    "sre_host.py",
    "release_manager.py",
    "release_runtime.py",
    "release_gate.py",
    "release_recovery.py",
    "release_verification.py",
    "deploy-prod.sh",
)
BUILD_INPUTS = (
    "Cargo.lock",
    "Cargo.toml",
    "web/package.json",
    "web/package-lock.json",
    "tools/jq_reconcile/requirements.txt",
)
COMMANDS = {"qsuite-ops": "permissions/qsuite-ops", "qsuite-release": "release/client"}
UNITS = ("qsuite-release.socket", "qsuite-release@.service")


def put(path, contents, mode=0o600):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(contents, encoding="utf8")
    path.chmod(mode)


def encoded(data):
    return json.dumps(data, indent=2, ensure_ascii=False, sort_keys=True) + "\n"


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def copy(src, dst, mode=0o644):
    if src.is_symlink() or not src.is_file() or not src.resolve().is_relative_to(ROOT):
        raise ValueError(f"not a repository file: {src}")
    dst.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(src, dst)
    dst.chmod(mode)


def system_files(base, cfg):
    lib = base / LIB
    put(lib / "devbox.json", encoded(cfg), 0o644)
    for module in ("permissions", "release"):
        for src in sorted((HERE / module).glob("*.py")):
            if not src.name.startswith("test_"):
                copy(src, lib / module / src.name)
    for item in (*COMMANDS.values(), "release/bin/scp", "release/guard-python"):
        copy(HERE / item, lib / item, 0o755)
    copy(HERE / "release/gh-format.yml", lib / "release/gh-format.yml")
    for name in UNITS:
        copy(HERE / "systemd" / name, lib / "systemd" / name)
    pinned = {}
    for path in [
        *("scripts/" + name for name in SCRIPTS),
        "deploy/docker-compose.master.yml",
    ]:
        copy(ROOT / path, lib / path, 0o755 if path.endswith(".sh") else 0o644)
        pinned[Path(path).name] = digest(lib / path)
    put(lib / "script-sha256.json", encoded(pinned), 0o644)
    put(
        lib / "build-input-sha256.json",
        encoded({k: digest(ROOT / k) for k in BUILD_INPUTS}),
        0o644,
    )
    for name, rel in COMMANDS.items():
        link = base / "usr/local/bin" / name
        link.parent.mkdir(exist_ok=True, parents=True)
        link.symlink_to(Path("../libexec/qsuite-devbox") / rel)


def user_files(home, cfg):
    runtime = home / RUNTIME
    for name in (
        "heartbeat.py",
        "approval_watch.py",
        "trial.py",
        "pyproject.toml",
        "uv.lock",
    ):
        copy(HERE / "heartbeat" / name, runtime / name, 0o600)
    copy(HERE / "heartbeat/heartbeat", home / ".local/bin/heartbeat", 0o700)
    put(runtime / "devbox.json", encoded(cfg))
    for unit in (HERE / "systemd").glob("devbox-*"):
        copy(unit, home / ".config/systemd/user" / unit.name, 0o600)
    for rule in (HERE / "permissions").glob("*.rules"):
        copy(rule, home / ".codex/rules" / ("qsuite-devbox-" + rule.name), 0o600)
    common = (HERE / "env/common.md").read_text().strip()
    roles = roles_of(cfg["threads"])
    for role, prompt in prompts(roles=roles).items():
        env_name = "rd.md" if is_rd_role(role) else role + ".md"
        mapping = (HERE / "env" / env_name).read_text()
        reports = ".dev-home/reports/" + (
            role + "/" if is_rd_role(role) and role != "rd" else ""
        )
        mapping = mapping.replace("@ROLE@", role).replace("@REPORTS@", reports)
        put(runtime / "env" / (role + ".md"), common + "\n" + mapping)
        put(home / ".config/heartbeat" / (role + ".txt"), prompt + "\n")
        job = {
            "name": role,
            "thread": cfg["threads"][role],
            "project": cfg["project"],
            "seconds": cfg["interval_seconds"],
            "prompt": prompt,
            "enabled": False,
            "next": 0,
            "pending": None,
            "sent": 0,
            "completed": 0,
            "failures": 0,
            "limit": 0,
        }
        put(home / STATE / "jobs" / (role + ".json"), encoded(job))


def access_files(folder, cfg):
    """Generate only fragments for operator review, never read or change authorized_keys."""
    for role, command in (("sre", "reader.py"), ("release", "gate.py")):
        home = cfg["home" if role == "sre" else "release_home"]
        put(
            folder / (role + ".conf"),
            f"""Host aliyun
    HostName {cfg["production_host"]}
    User {cfg["production_user"]}
    IdentityFile {home}/.ssh/qsuite_{role}_ed25519
    UserKnownHostsFile {home}/.ssh/qsuite_known_hosts
    GlobalKnownHostsFile /dev/null
    StrictHostKeyChecking yes
    BatchMode yes
    IdentitiesOnly yes
    ForwardAgent no
    ClearAllForwardings yes
    ConnectTimeout 8
""",
        )
        put(
            folder / (role + ".authorized_keys.in"),
            f'from="{cfg["source_ip"]}",restrict,command="/usr/bin/python3 -I -B /usr/local/libexec/qsuite-production/{command}" @PUBLIC_KEY@\n',
        )


def render(out, cfg):
    """Separate deployment targets so no production SSH material enters the checkout."""
    system = out / "system"
    system_files(system, cfg)
    user_files(out / "user", cfg)
    access_files(out / "access", cfg)
    production = out / "production"
    subprocess.run(
        [
            sys.executable,
            "-I",
            "-B",
            str(system / LIB / "release/generate.py"),
            "--output",
            str(production),
        ],
        check=True,
    )
    units = system / "etc/systemd/system"
    units.mkdir(parents=True)
    for name in UNITS:
        file = production / name
        file.rename(units / name)
        (units / name).chmod(0o644)
    for f in production.iterdir():
        f.chmod(0o644)
        if f.suffix == ".sh":
            subprocess.run(["bash", "-n", str(f)], check=True)
    for f in out.rglob("*"):
        if f.is_file() and (
            f.suffix == ".py"
            or f.name in ("qsuite-ops", "client", "guard-python", "scp")
        ):
            compile(f.read_bytes(), str(f), "exec")
    for role in roles_of(cfg["threads"]):
        job = json.loads((out / "user" / STATE / "jobs" / (role + ".json")).read_text())
        if job["enabled"] or not job["prompt"].strip():
            raise ValueError("invalid initial task")
