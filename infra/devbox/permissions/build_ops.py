"""Git worktrees for QSuite and isolated, offline build actions."""

import fcntl
import hashlib
import json
import os
import re
import shutil
import tempfile
import tomllib
from pathlib import Path

from ops import (
    HOME,
    PROXY,
    RECONCILE_ENV,
    ROOT,
    STATE,
    URL,
    checked_dir,
    git_config,
    output,
    private,
    require,
    run,
    secure_read,
)
from settings import BUILD_PINS

GIT = "/usr/bin/git"
RUST = HOME / ".rustup/toolchains/stable-x86_64-unknown-linux-gnu"
NODE = HOME / ".local"
LOCKS = BUILD_PINS


def tree_path(tid, name):
    require(
        re.fullmatch(r"[a-z][a-z0-9_-]{0,30}", name) and name != "main",
        "use a dedicated tree label",
    )
    return private(ROOT / ".dev-home" / "ops-trees" / tid) / name


def get_tree(tid, name):
    if name == "main":
        return ROOT
    tree = checked_dir(tree_path(tid, name))
    saved = secure_read(STATE / tid / ("tree-" + name), 1024)
    require(secure_read(tree / ".git", 1024) == saved, "unregistered worktree")
    return tree


def git_action(tid, op, tail):
    git_config()
    if op == "fetch":
        require(not tail)
        return run(
            [
                GIT,
                "fetch",
                "--no-tags",
                "--no-write-fetch-head",
                "--no-recurse-submodules",
                URL,
                "refs/heads/main:refs/remotes/origin/main",
            ]
        ).returncode
    require(len(tail) == (2 if op == "tree-add" else 1))
    name = tail[0]
    dest = tree_path(tid, name)
    flag = private(STATE / tid) / ("tree-" + name)
    if op == "tree-add":
        ref = tail[1]
        require(
            ref == "origin/main" or re.fullmatch("[a-f0-9]{7,64}", ref),
            "use a commit on origin/main",
        )
        sha = output(
            [GIT, "rev-parse", "--verify", "--end-of-options", ref + "^{commit}"]
        )
        require(
            run([GIT, "merge-base", "--is-ancestor", sha, "origin/main"]).returncode
            == 0
        )
        require(not flag.exists() and not dest.exists() and not dest.is_symlink())
        r = run([GIT, "worktree", "add", "--detach", str(dest), sha])
        if not r.returncode:
            with flag.open("xb") as f:
                f.write(secure_read(dest / ".git", 1024))
            print(dest)
        return r.returncode
    get_tree(tid, name)
    require(
        not output(
            [
                GIT,
                "-C",
                str(dest),
                "status",
                "--porcelain",
                "--ignored",
                "--untracked-files=all",
            ]
        ),
        "tree contains local or ignored changes",
    )
    require(
        run(
            [
                GIT,
                "merge-base",
                "--is-ancestor",
                output([GIT, "-C", str(dest), "rev-parse", "HEAD"]),
                "origin/main",
            ]
        ).returncode
        == 0
    )
    r = run([GIT, "worktree", "remove", str(dest)])
    if not r.returncode:
        flag.unlink()
        bins_dir = STATE / tid / "cache" / "bins" / name
        if bins_dir.exists() and not bins_dir.is_symlink() and bins_dir.resolve() == bins_dir:
            shutil.rmtree(bins_dir)
    return r.returncode


BINARIES = ("qsuite", "qsuited", "qworker", "qdata")


def workspace_packages(root):
    data = tomllib.loads(secure_read(root / "Cargo.toml", 500000).decode())
    members = data.get("workspace", {}).get("members", [])
    packages = {}
    for member in members:
        rel = Path(member)
        require(
            isinstance(member, str)
            and not rel.is_absolute()
            and ".." not in rel.parts,
            "invalid workspace member",
        )
        member_dir = root / rel
        if not member_dir.is_dir() or member_dir.resolve() != member_dir:
            continue
        manifest = tomllib.loads(
            secure_read(member_dir / "Cargo.toml", 200000).decode()
        )
        pkg_name = manifest.get("package", {}).get("name")
        if isinstance(pkg_name, str) and re.fullmatch(r"[a-z][a-z0-9_-]{0,63}", pkg_name):
            packages[pkg_name] = {
                "member": member,
                "has_lib": (member_dir / "src/lib.rs").is_file(),
            }
    return packages


def tree_head(root):
    if (root / ".git").exists():
        res = run([GIT, "-C", str(root), "rev-parse", "--verify", "HEAD"], capture=True)
        if res.returncode == 0:
            return res.stdout.decode().strip()
    return ""


def invalidate_workspace_fingerprints(cache, root, name, profile):
    state_file = cache / f"last-{profile}.json"
    sha = tree_head(root)
    current = {"tree": name, "sha": sha}
    if state_file.is_file() and state_file.resolve() == state_file:
        try:
            if json.loads(secure_read(state_file, 4096)) == current:
                return sha
        except (ValueError, Denied):
            pass
    if state_file.exists() or state_file.is_symlink():
        state_file.unlink()
    stems = set()
    for pkg in workspace_packages(root):
        stems.add(pkg)
        stems.add(pkg.replace("-", "_"))
    profile_dir = cache / "target" / profile
    fp_dir = profile_dir / ".fingerprint"
    if fp_dir.is_dir() and not fp_dir.is_symlink() and fp_dir.resolve() == fp_dir:
        prefixes = tuple(stem + "-" for stem in stems)
        for entry in list(fp_dir.iterdir()):
            if entry.name.startswith(prefixes):
                if entry.is_dir() and not entry.is_symlink():
                    shutil.rmtree(entry)
                else:
                    entry.unlink(missing_ok=True)
    if (
        profile_dir.is_dir()
        and not profile_dir.is_symlink()
        and profile_dir.resolve() == profile_dir
    ):
        for binary in BINARIES:
            path = profile_dir / binary
            if path.is_symlink() or path.is_file():
                path.unlink(missing_ok=True)
    return sha


def record_build_state(cache, name, sha, profile):
    dest = cache / f"last-{profile}.json"
    with tempfile.NamedTemporaryFile("w", dir=cache, delete=False) as f:
        json.dump({"tree": name, "sha": sha}, f)
        f.flush()
        os.fsync(f.fileno())
    os.replace(f.name, dest)


def snapshot_bins(cache, name, sha, profile):
    profile_dir = cache / "target" / profile
    if (
        not profile_dir.is_dir()
        or profile_dir.is_symlink()
        or profile_dir.resolve() != profile_dir
    ):
        return
    copied = []
    dest = None
    for binary in BINARIES:
        src = profile_dir / binary
        if not src.is_file() or src.is_symlink() or src.resolve() != src:
            continue
        if dest is None:
            dest = private(cache / "bins" / name / profile)
        with tempfile.NamedTemporaryFile(dir=dest, delete=False) as out:
            tmp = Path(out.name)
            try:
                with src.open("rb") as inp:
                    shutil.copyfileobj(inp, out)
                out.flush()
                os.fchmod(out.fileno(), 0o700)
                os.fsync(out.fileno())
                os.replace(tmp, dest / binary)
            except BaseException:
                tmp.unlink(missing_ok=True)
                raise
        copied.append(binary)
    if copied and dest is not None:
        manifest = dest / "manifest.json"
        with tempfile.NamedTemporaryFile("w", dir=dest, delete=False) as f:
            json.dump(
                {"tree": name, "sha": sha, "profile": profile, "binaries": copied}, f
            )
            f.flush()
            os.fsync(f.fileno())
        os.replace(f.name, manifest)
        print(f"qsuite-ops bins ({profile}): {dest} @ {sha[:12] or 'unknown'}")


def verify_inputs(root):
    for src, h in LOCKS.items():
        require(
            hashlib.sha256(secure_read(root / src, 4000000)).hexdigest() == h,
            "dependency file changed: " + src,
        )
    for path in [
        ".cargo",
        ".npmrc",
        "web/.npmrc",
        "rust-toolchain",
        "rust-toolchain.toml",
    ]:
        require(
            not (root / path).exists() and not (root / path).is_symlink(),
            "unreviewed project config",
        )


GUARD_INIT = r"""
from pathlib import Path
import sys,subprocess,os
p=Path('/project/.git')
if p.is_file():p.unlink()
subprocess.run(['git','init','-q','--object-format=sha256','-b','main'],check=True)
(p/'objects/info/alternates').write_text('/git-input\n')
subprocess.run(['git','update-ref','HEAD',sys.argv[1]],check=True)
subprocess.run(['git','read-tree','HEAD'],check=True)
os.execv('/bin/bash',['bash','scripts/qa-check.sh','guards'])
"""


def box(root, cache, args, *, network=False, web=False, target_profile=None):
    # Only expose source, toolchains and separate disposable build outputs.
    require(target_profile in (None, "release"))
    private(cache / "target")
    private(cache / "node_modules")
    private(cache / "registry")
    if target_profile == "release":
        release_dir = cache / "target" / "release"
        require(
            release_dir.is_dir() and release_dir.resolve() == release_dir,
            "missing release target; run build-release first",
        )
        for binary in ("qsuite", "qsuited", "qworker"):
            path = release_dir / binary
            require(
                path.is_file() and path.resolve() == path,
                f"missing release binary ({binary}); run build-release first",
            )
        build_binds = [
            "--tmpfs",
            "/build",
            "--dir",
            "/build/release",
            "--ro-bind",
            str(release_dir),
            "/build/release",
        ]
    else:
        build_binds = ["--bind", str(cache / "target"), "/build"]
    binds = [
        "/usr/bin/bwrap",
        "--die-with-parent",
        "--new-session",
        "--unshare-all",
        "--cap-drop",
        "ALL",
        "--ro-bind",
        "/usr",
        "/usr",
        "--symlink",
        "usr/lib",
        "/lib",
        "--symlink",
        "usr/lib64",
        "/lib64",
        "--symlink",
        "usr/bin",
        "/bin",
        "--symlink",
        "usr/sbin",
        "/sbin",
        "--proc",
        "/proc",
        "--dev",
        "/dev",
        "--tmpfs",
        "/tmp",
        "--ro-bind",
        "/etc/alternatives",
        "/etc/alternatives",
        "--ro-bind",
        "/etc/ld.so.cache",
        "/etc/ld.so.cache",
        "--ro-bind",
        "/etc/hosts",
        "/etc/hosts",
        "--ro-bind",
        "/etc/passwd",
        "/etc/passwd",
        "--ro-bind",
        "/etc/group",
        "/etc/group",
        "--ro-bind",
        str(RUST),
        "/opt/rust",
        "--ro-bind",
        str(NODE / "bin/cargo-nextest"),
        "/opt/tools/cargo-nextest",
        "--ro-bind",
        str(NODE / "bin/node"),
        "/opt/tools/node",
        "--ro-bind",
        str(NODE / "lib/node_modules/npm"),
        "/opt/npm",
        "--ro-bind",
        str(HOME / ".cargo/config.toml"),
        "/home/dev/.cargo/config.toml",
        "--ro-bind",
        RECONCILE_ENV,
        RECONCILE_ENV,
        "--ro-bind",
        str(NODE / "share/uv/python"),
        str(NODE / "share/uv/python"),
        *(
            ["--ro-bind", str(root), "/project"]
            if network
            else ["--overlay-src", str(root), "--tmp-overlay", "/project"]
        ),
        *build_binds,
        "--bind" if network else "--ro-bind",
        str(cache / "registry"),
        "/home/dev/.cargo/registry",
    ]
    if not network and args == ["bash", "scripts/qa-check.sh", "guards"]:
        # This worktree is a tmpfs overlay. Expose only Git objects, never host config or credentials.
        sha = output([GIT, "-C", str(root), "rev-parse", "--verify", "HEAD"])
        require(re.fullmatch("[a-f0-9]{64}", sha))
        binds += ["--ro-bind", str(checked_dir(ROOT / ".git/objects")), "/git-input"]
        args = ["python3", "-I", "-B", "-c", GUARD_INIT, sha]
    if (root / ".dev-home").is_dir():
        binds += ["--tmpfs", "/project/.dev-home"]
    if (root / ".git").is_dir():
        binds += ["--tmpfs", "/project/.git"]
    if (root / "target").is_dir():
        binds += ["--tmpfs", "/project/target"]
    if web:
        private(cache / "node_modules" / ".vite-temp")
        binds += ["--tmpfs", "/web"]
        front = checked_dir(root / "web")
        for item in ["package.json", "package-lock.json"] + (
            []
            if network
            else ["src", "public", "index.html", "tsconfig.json", "vite.config.ts"]
        ):
            src = front / item
            require(src.exists() and src.resolve() == src, "invalid web source")
            binds += ["--ro-bind", str(src), "/web/" + item]
        binds += [
            "--bind" if network else "--ro-bind",
            str(cache / "node_modules"),
            "/web/node_modules",
        ]
        if not network:
            binds += ["--tmpfs", "/web/node_modules/.vite-temp"]
    env = {
        "HOME": "/home/dev",
        "USER": "dev",
        "LANG": "C.UTF-8",
        "PATH": "/opt/rust/bin:/opt/tools:/usr/bin:/bin",
        "CARGO_TARGET_DIR": "/build",
        "CARGO_BUILD_BUILD_DIR": "/build",
        "CARGO_NET_OFFLINE": "false" if network else "true",
        "CARGO_BUILD_JOBS": "8",
        "CARGO_TERM_COLOR": "never",
        "NEXTEST_NO_INPUT": "1",
        "CARGO_HOME": "/home/dev/.cargo",
        "NPM_CONFIG_CACHE": "/tmp/npm",
        "CI": "true",
        "PYTHONDONTWRITEBYTECODE": "1",
        "QSUITE_RECONCILE_PYTHON": str(Path(RECONCILE_ENV) / ".venv/bin/python"),
    }
    if network:
        binds += [
            "--share-net",
            "--ro-bind",
            "/etc/resolv.conf",
            "/etc/resolv.conf",
            "--ro-bind",
            "/etc/ssl",
            "/etc/ssl",
        ]
        env.update(HTTPS_PROXY=PROXY, HTTP_PROXY=PROXY)
    binds += ["--chdir", "/web" if web else "/project", "--", *args]
    return run(binds, env=env, cwd=ROOT, seconds=2400).returncode


def develop(tid, op, tail):
    if op in ("fetch", "tree-add", "tree-remove"):
        with (STATE / "git.lock").open("a") as f:
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return git_action(tid, op, tail)
    if op in ("check-pkg", "test-pkg"):
        require(len(tail) == 2)
        name, pkg = tail
        require(re.fullmatch(r"[a-z][a-z0-9_-]{0,63}", pkg), "invalid package name")
    else:
        require(len(tail) <= 1)
        name = tail[0] if tail else "main"
        pkg = None
    root = get_tree(tid, name)
    # Build caches live outside the checkout. Never share writable artifacts across threads.
    cache = private(STATE / tid / "cache")
    with (cache / "lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if not (cache / "registry").exists():
            shutil.copytree(HOME / ".cargo/registry", cache / "registry", symlinks=True)
        if op == "rd-quality":
            sha = invalidate_workspace_fingerprints(cache, root, name, "debug")
            for cmd in (
                ["cargo", "fmt", "--check"],
                ["bash", "scripts/qa-check.sh", "guards"],
                [
                    "cargo",
                    "clippy",
                    "--locked",
                    "--offline",
                    "--all-targets",
                    "--",
                    "-D",
                    "warnings",
                ],
                [
                    "cargo",
                    "check",
                    "--locked",
                    "--offline",
                    "-p",
                    "qsuite-worker-proto",
                    "--lib",
                ],
                [
                    "cargo",
                    "check",
                    "--locked",
                    "--offline",
                    "-p",
                    "qsuited",
                    "--bins",
                ],
            ):
                print("Checking", " ".join(cmd), flush=True)
                rc = box(root, cache, cmd)
                if rc:
                    return rc
            record_build_state(cache, name, sha, "debug")
            return 0
        if op == "check-pkg":
            info = workspace_packages(root).get(pkg)
            require(info is not None, "unknown workspace package")
            sha = invalidate_workspace_fingerprints(cache, root, name, "debug")
            if info["has_lib"]:
                rc = box(
                    root,
                    cache,
                    ["cargo", "check", "--locked", "--offline", "-p", pkg, "--lib"],
                )
                if rc:
                    return rc
            rc = box(
                root,
                cache,
                ["cargo", "check", "--locked", "--offline", "-p", pkg, "--all-targets"],
            )
            if rc == 0:
                record_build_state(cache, name, sha, "debug")
            return rc
        if op == "test-pkg":
            info = workspace_packages(root).get(pkg)
            require(info is not None, "unknown workspace package")
            sha = invalidate_workspace_fingerprints(cache, root, name, "debug")
            if pkg == "qsuited":
                rc = box(
                    root,
                    cache,
                    ["cargo", "build", "--offline", "--locked", "--bin", "qworker"],
                )
                if rc:
                    return rc
            rc = box(
                root,
                cache,
                [
                    "cargo",
                    "nextest",
                    "run",
                    "--offline",
                    "--locked",
                    "-p",
                    pkg,
                    "--profile",
                    "ci",
                    "--status-level",
                    "fail",
                    "--test-threads",
                    "8",
                    "--no-fail-fast",
                ],
            )
            if rc == 0:
                record_build_state(cache, name, sha, "debug")
            return rc
        if op == "rd-web-check":
            rc = box(
                root,
                cache,
                ["node", "node_modules/typescript/bin/tsc", "--noEmit"],
                web=True,
            )
            if rc:
                return rc
            op = "web"
        if op == "isolation":
            return box(
                root,
                cache,
                [
                    "/usr/bin/python3",
                    "-I",
                    "-c",
                    "from pathlib import Path;import os,socket;assert not any(Path(x).exists() for x in ('/home/dev/.ssh','/home/dev/.config/gh','/home/dev/.codex','/run/docker.sock'));assert not any(k in os.environ for k in ('GH_TOKEN','GITHUB_TOKEN','SSH_AUTH_SOCK'));assert all(n=='lo' for i,n in socket.if_nameindex());print('isolation OK: loopback only, no SSH, GitHub, Codex or Docker credentials')",
                ],
            )
        if op == "deps":
            verify_inputs(root)
            r = box(
                root,
                cache,
                ["cargo", "fetch", "--locked", "--target", "x86_64-unknown-linux-gnu"],
                network=True,
            )
            if r:
                return r
            return box(
                root,
                cache,
                [
                    "node",
                    "/opt/npm/bin/npm-cli.js",
                    "ci",
                    "--ignore-scripts",
                    "--no-audit",
                    "--no-fund",
                    "--registry=https://registry.npmjs.org",
                ],
                network=True,
                web=True,
            )
        if op == "web":
            return box(
                root,
                cache,
                [
                    "node",
                    "node_modules/vite/bin/vite.js",
                    "build",
                    "--outDir",
                    "/build/web-output",
                    "--emptyOutDir",
                ],
                web=True,
            )
        if op == "reconcile":
            return box(
                root,
                cache,
                [
                    str(Path(RECONCILE_ENV) / ".venv/bin/python"),
                    "-B",
                    "-m",
                    "unittest",
                    "discover",
                    "-s",
                    "tools/jq_reconcile",
                    "-p",
                    "test_*.py",
                ],
            )
        require(op in ("quick", "build", "build-release", "reconcile-release", "test"))
        flags = ["--offline", "--locked"]
        if op in ("build-release", "reconcile-release"):
            sha = invalidate_workspace_fingerprints(cache, root, name, "release")
            rc = box(
                root,
                cache,
                ["cargo", "build", "--release", *flags, "--workspace", "--bins"],
            )
            if rc:
                return rc
            record_build_state(cache, name, sha, "release")
            snapshot_bins(cache, name, sha, "release")
            if op == "build-release":
                return 0
            return box(
                root,
                cache,
                [
                    str(Path(RECONCILE_ENV) / ".venv/bin/python"),
                    "-B",
                    "-m",
                    "unittest",
                    "discover",
                    "-s",
                    "tools/jq_reconcile",
                    "-p",
                    "test_*.py",
                ],
                target_profile="release",
            )
        sha = invalidate_workspace_fingerprints(cache, root, name, "debug")
        rc = box(
            root,
            cache,
            [
                "cargo",
                "build",
                *flags,
                *(["--bin", "qworker"] if op == "quick" else ["--workspace", "--bins"]),
            ],
        )
        if rc:
            return rc
        record_build_state(cache, name, sha, "debug")
        snapshot_bins(cache, name, sha, "debug")
        if op == "build":
            return 0
        return box(
            root,
            cache,
            [
                "cargo",
                "nextest",
                "run",
                *flags,
                *(
                    ["-p", "qworker"]
                    if op == "quick"
                    else ["--workspace", "--profile", "ci"]
                ),
                "--status-level",
                "fail",
                "--test-threads",
                "8",
                "--no-fail-fast",
            ],
        )
