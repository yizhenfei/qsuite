import os
import subprocess
import sys
import tempfile
from pathlib import Path

SUITES = ("guards", "rust", "web", "reconcile")


def required(paths):
    checks = set()
    for path in paths:
        if path.startswith("web/"):
            checks.add("web")
        elif path.startswith(("tools/jq_reconcile/", "factors/")):
            checks.add("reconcile")
        elif path.startswith(("crates/", "bins/", ".cargo/")) or path.endswith(
            (".rs", "Cargo.toml", "Cargo.lock", ".sql")
        ):
            checks.add("rust")
        else:
            checks.add("guards")
    return sorted(checks)


def identity(candidate):
    return {field: candidate[field] for field in ("base", "target", "ci_run", "ci_attempt")}


def commands(suites):
    if not suites or not set(suites) <= set(SUITES):
        raise ValueError("Select one or more supported verification suites")
    for name in SUITES:
        if name not in suites:
            continue
        if name == "reconcile":
            # Workbench tests rebuild individual packages. Restore the Dockerfile's joint
            # build so the CLI used for numeric comparisons has the same Cargo features.
            yield [
                "cargo",
                "build",
                "--locked",
                "--bin",
                "qsuited",
                "--bin",
                "qworker",
                "--bin",
                "qdata",
                "--bin",
                "qsuite",
            ]
        yield ["bash", "scripts/qa-check.sh", name]


def _validate(tree, target):
    def git(*args):
        return subprocess.check_output(["git", *args], cwd=tree, text=True, timeout=30).strip()

    if git("rev-parse", "HEAD") != target or git("status", "--porcelain") or git("branch", "--show-current"):
        raise ValueError("Verification requires the exact clean detached candidate")


def run(tree, target, suites):
    _validate(tree, target)
    with tempfile.TemporaryDirectory(prefix="qsuite-verification-") as scratch:
        work = Path(scratch)
        home = work / "home"
        home.mkdir(mode=0o700)
        env = {
            k: os.environ[k] for k in ("PATH", "LANG", "LC_ALL", "QSUITE_RECONCILE_PYTHON") if k in os.environ
        }
        env.update(
            HOME=str(home),
            TMPDIR=str(work),
            CI="true",
            GIT_CONFIG_GLOBAL=os.devnull,
            CARGO_HOME=os.environ.get("CARGO_HOME", str(Path.home() / ".cargo")),
            RUSTUP_HOME=os.environ.get("RUSTUP_HOME", str(Path.home() / ".rustup")),
            CARGO_NET_OFFLINE="true",
            CARGO_TARGET_DIR=str(work / "target"),
            CARGO_BUILD_BUILD_DIR=str(work / "target"),
            CARGO_PROFILE_DEV_DEBUG="0",
            CARGO_PROFILE_TEST_DEBUG="0",
            npm_config_offline="true",
            PYTHONDONTWRITEBYTECODE="1",
        )
        if "web" in suites and (tree / "web/package-lock.json").is_file():
            cache = subprocess.check_output(
                ["npm", "config", "get", "cache"],
                cwd=work,
                text=True,
                timeout=20,
                env={
                    key: os.environ[key]
                    for key in ("PATH", "HOME", "npm_config_cache", "NPM_CONFIG_CACHE")
                    if key in os.environ
                },
            ).strip()
            if not Path(cache).is_absolute():
                raise ValueError("Cannot locate the npm cache")
            env["npm_config_cache"] = cache
        for argv in commands(suites):
            subprocess.run(argv, cwd=tree, env=env, check=True, timeout=3600, stdout=sys.stderr)
        _validate(tree, target)
