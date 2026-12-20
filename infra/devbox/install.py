"""Install reviewed system and private user files in separate steps. Never start a job."""

import argparse
import contextlib
import fcntl
import json
import os
import pwd
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from bundle import LIB, RUNTIME, STATE, digest, encoded, render
from configuration import HERE, ROOT, rd_roles, read_config, roles_of, secondary_rd_roles


def validate_host(cfg, *, system):
    if not sys.platform.startswith("linux"):
        raise ValueError("live installation requires Linux")
    user = pwd.getpwnam(cfg["user"])
    if user.pw_uid != cfg["uid"] or user.pw_dir != cfg["home"]:
        raise ValueError("account, uid and home do not match")
    if system:
        if os.geteuid() != 0:
            raise ValueError("system files require root")
        release = pwd.getpwnam(cfg["release_user"])
        if release.pw_uid in (0, user.pw_uid) or release.pw_dir != cfg["release_home"]:
            raise ValueError("invalid release account")
        return
    if os.geteuid() != user.pw_uid or Path.home() != Path(user.pw_dir):
        raise ValueError("run user installation as the developer account")
    if ROOT != Path(cfg["project"]):
        raise ValueError("run user installation from the configured project")
    if not shutil.which("uv"):
        raise ValueError("uv is required for the locked scheduler environment")


def existing_jobs(home, cfg, generated):
    """Merge only changeable schedule fields, never transfer ownership or replay a turn."""
    jobs = home / STATE / "jobs"
    roles = set(roles_of(cfg["threads"]))
    for file in jobs.glob("*.json"):
        if file.is_symlink():
            raise ValueError("linked job file")
        old = json.loads(file.read_text())
        name = file.stem
        if name not in roles:
            if old["thread"] in cfg["threads"].values():
                raise ValueError("a thread already belongs to another job")
            continue
        new_file = generated / STATE / "jobs" / file.name
        new = json.loads(new_file.read_text())
        if not all(old[k] == new[k] for k in ("name", "project", "thread")):
            raise ValueError("refusing to rebind existing role " + name)
        if old["enabled"] or old["pending"] is not None:
            raise ValueError("pause and drain existing role before upgrade: " + name)
        old.update(seconds=new["seconds"], prompt=new["prompt"])
        new_file.write_text(encoded(old))


def safe_parent(path, base, *, system):
    if not path.is_relative_to(base) or path.resolve() != path:
        raise ValueError(f"unexpected path or link: {path}")
    if system:
        for d in (path, *path.parents):
            if d.exists() and (d.stat().st_uid != 0 or d.stat().st_mode & 0o022):
                raise ValueError(f"untrusted system parent: {d}")


@contextlib.contextmanager
def install_files(source, base, *, system, upgrade):
    # All collision checks precede replacement. Roll back the managed files on any failure.
    planned = []
    for src in sorted(source.rglob("*")):
        if not src.is_symlink() and src.is_dir():
            continue
        dst = base / src.relative_to(source)
        safe_parent(dst.parent, base, system=system)
        if dst.is_symlink():
            if src.is_symlink() and os.readlink(dst) == os.readlink(src):
                continue
            raise ValueError(f"refusing to replace link: {dst}")
        if dst.exists():
            if (
                not dst.is_file()
                or dst.stat().st_uid != os.geteuid()
                or dst.stat().st_nlink != 1
            ):
                raise ValueError(f"unsafe destination: {dst}")
            if (
                not src.is_symlink()
                and digest(src) == digest(dst)
                and src.stat().st_mode & 0o777 == dst.stat().st_mode & 0o777
            ):
                continue
            if not upgrade:
                raise ValueError(
                    f"changed managed file: {dst}; review before --upgrade"
                )
        planned.append((src, dst))
    with contextlib.ExitStack() as temporary, contextlib.ExitStack() as rollback:
        for src, dst in planned:
            parents = [p for p in (dst.parent, *dst.parent.parents) if not p.exists()]
            for parent in reversed(parents):
                parent.mkdir(mode=0o700)
                if system:
                    parent.chmod(0o755)
            tmp = Path(
                temporary.enter_context(tempfile.TemporaryDirectory(dir=dst.parent))
            )
            if dst.exists():
                shutil.copy2(dst, tmp / "previous")
                rollback.callback(os.replace, tmp / "previous", dst)
            else:
                rollback.callback(dst.unlink, missing_ok=True)
            if src.is_symlink():
                (tmp / "new").symlink_to(os.readlink(src))
            else:
                shutil.copy2(src, tmp / "new")
            os.replace(tmp / "new", dst)
        yield len(planned)
        rollback.pop_all()


@contextlib.contextmanager
def locks(home):
    data = home / STATE
    safe_parent(data, home, system=False)
    data.mkdir(mode=0o700, parents=True, exist_ok=True)
    with contextlib.ExitStack() as stack:
        for name in ("lock", "approval-watch.lock"):
            f = stack.enter_context((data / name).open("a"))
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def apply(stage, cfg, *, system, upgrade):
    validate_host(cfg, system=system)
    if system:
        with install_files(
            stage / "system", Path("/"), system=True, upgrade=upgrade
        ) as count:
            print("Installed system files:", count)
        return
    home = Path(cfg["home"])
    if (Path("/") / LIB / "devbox.json").read_bytes() != (
        stage / "system" / LIB / "devbox.json"
    ).read_bytes():
        raise ValueError("system and user configurations differ")
    with locks(home):
        existing_jobs(home, cfg, stage / "user")
        with install_files(
            stage / "user", home, system=False, upgrade=upgrade
        ) as count:
            for sub in (*secondary_rd_roles(cfg["threads"]), "release"):
                reports = ROOT / ".dev-home/reports" / sub
                safe_parent(reports, ROOT, system=False)
                reports.mkdir(mode=0o700, parents=True, exist_ok=True)
            cache_root = home / ".cache"
            cache_root.mkdir(parents=True, exist_ok=True)
            resolved_cache = cache_root.resolve(strict=True)
            if not resolved_cache.is_dir():
                raise ValueError(f"invalid cache directory: {cache_root}")
            (resolved_cache / "sccache").mkdir(mode=0o700, parents=True, exist_ok=True)
            agent_cache_base = resolved_cache / "qsuite-agents"
            for role in (*rd_roles(cfg["threads"]), "qa"):
                (agent_cache_base / role / "target").mkdir(
                    mode=0o700, parents=True, exist_ok=True
                )
            for obsolete in (
                home / ".codex/rules/qsuite-devbox-rd.rules",
                home / ".codex/rules/qsuite-devbox-qa.rules",
            ):
                if (
                    obsolete.exists()
                    and not obsolete.is_symlink()
                    and obsolete.is_file()
                    and obsolete.stat().st_uid == os.geteuid()
                ):
                    obsolete.unlink(missing_ok=True)
            runtime = home / RUNTIME
            subprocess.run(
                ["uv", "sync", "--locked", "--no-dev", "--project", str(runtime)],
                check=True,
            )
            subprocess.run(
                [str(home / ".local/bin/heartbeat"), "alerts"],
                check=True,
                stdout=subprocess.DEVNULL,
            )
            print("Installed user files:", count, "(no roles started)")


def verify(stage, cfg):
    validate_host(cfg, system=False)
    home = Path(cfg["home"])
    for source, dst in ((stage / "system", Path("/")), (stage / "user", home)):
        for src in source.rglob("*"):
            if not src.is_file():
                continue
            installed = dst / src.relative_to(source)
            if src.parent == source / STATE / "jobs":
                actual = json.loads(installed.read_text())
                expected = json.loads(src.read_text())
                if any(
                    expected[k] != actual[k]
                    for k in ("name", "project", "thread", "prompt", "seconds")
                ):
                    raise ValueError(f"job drift: {installed.name}")
            elif src.is_symlink():
                if not installed.is_symlink() or os.readlink(src) != os.readlink(
                    installed
                ):
                    raise ValueError(f"entry mismatch: {installed}")
            elif installed.is_symlink() or digest(src) != digest(installed):
                raise ValueError(f"file drift: {installed}")
    for path in (
        cfg["gh"],
        "/usr/bin/bwrap",
        "/usr/bin/git",
        home / ".local/bin/codex",
        Path(cfg["reconcile_env"]) / ".venv/bin/python",
        home / RUNTIME / ".venv/bin/python",
    ):
        if not os.access(path, os.X_OK):
            raise ValueError(f"missing prerequisite: {path}")
    subprocess.run([str(home / ".local/bin/heartbeat"), "list"], check=True)


def main():
    os.umask(0o077)
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--config", type=Path, default=HERE / "config.example.toml")
    modes = p.add_mutually_exclusive_group()
    modes.add_argument(
        "--stage", type=Path, help="render to a new directory outside the repository"
    )
    for mode in ("check", "system", "user", "verify"):
        modes.add_argument("--" + mode, action="store_true")
    p.add_argument(
        "--upgrade", action="store_true", help="replace reviewed managed files only"
    )
    opts = p.parse_args()
    if opts.upgrade and not (opts.user or opts.system):
        p.error("--upgrade requires --user or --system")
    cfg = read_config(opts.config, live=opts.system or opts.user or opts.verify)
    if opts.stage:
        stage = opts.stage.resolve()
        if stage.is_relative_to(ROOT):
            p.error("stage outside the repository")
        with tempfile.TemporaryDirectory(dir=stage.parent) as tmp:
            render(Path(tmp), cfg)
            if stage.exists() or stage.is_symlink():
                raise FileExistsError(stage)
            os.rename(tmp, stage)
        print("Rendered offline bundle:", stage)
        return
    with tempfile.TemporaryDirectory() as tmp:
        stage = Path(tmp)
        render(stage, cfg)
        if opts.system or opts.user:
            apply(stage, cfg, system=opts.system, upgrade=opts.upgrade)
        elif opts.verify:
            verify(stage, cfg)
        else:
            print(
                f"Validated system, user and production bundles. {len(roles_of(cfg['threads']))} paused roles. No host changes."
            )


if __name__ == "__main__":
    try:
        main()
    except (
        KeyError,
        TypeError,
        ValueError,
        OSError,
        subprocess.CalledProcessError,
    ) as error:
        sys.exit(f"DevBox installation stopped: {error}")
