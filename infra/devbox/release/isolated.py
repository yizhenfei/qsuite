import subprocess
import sys
import tempfile
from pathlib import Path

from config import CONFIG

D = Path(CONFIG["release_home"])
P = Path(__file__).resolve().parent


def run(tree, target, suites):
    import release_verification as v

    v._validate(tree, target)
    with tempfile.TemporaryDirectory(prefix="offline-", dir=D) as scratch:
        a = [
            "/usr/bin/bwrap",
            "--unshare-all",
            "--new-session",
            "--die-with-parent",
            "--cap-drop",
            "ALL",
            "--proc",
            "/proc",
            "--dev",
            "/dev",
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
            "--bind",
            scratch,
            "/tmp",
            "--dir",
            "/home/test",
            "--dir",
            "/home/test/.cargo",
            "--chdir",
            "/tmp",
        ]
        for path in [
            "/usr",
            "/etc/ld.so.cache",
            "/etc/alternatives",
            "/etc/hosts",
            "/etc/passwd",
            "/etc/group",
        ]:
            a += ["--ro-bind", path, path]
        for src, dst in [
            (D / "repo/.git/objects", "/objects"),
            (D / "tools", "/tools"),
            (D / "tools/python", str(Path(CONFIG["home"]) / ".local/share/uv/python")),
            (P.parent / "scripts/release_verification.py", "/verify.py"),
        ]:
            a += ["--ro-bind", str(src), dst]
        a += ["--", "/usr/bin/python3", "-I", "-B", "-c", INNER, target, *suites]
        env = {
            "PATH": "/tools/rust/bin:/tools/bin:/usr/bin:/bin",
            "HOME": "/home/test",
            "CARGO_HOME": "/home/test/.cargo",
            "LANG": "C.UTF-8",
            "GIT_CONFIG_GLOBAL": "/dev/null",
            "RUSTUP_HOME": "/home/test/.rustup",
            "QSUITE_RECONCILE_PYTHON": "/tools/reconcile/.venv/bin/python",
        }
        subprocess.run(
            a,
            env=env,
            cwd=D,
            check=True,
            timeout=16000,
            stdin=subprocess.DEVNULL,
            stdout=sys.stderr,
        )
    v._validate(tree, target)


INNER = """
from pathlib import Path
import os,sys,subprocess,importlib.util,shutil
target=sys.argv[1]
assert not Path('/run/docker.sock').exists() and not Path('/root/.ssh').exists()
root=Path('/tmp/candidate')
root.mkdir()
def git(*args):subprocess.run(['git',*args],cwd=root,check=True)
git('init','-q','--object-format=sha256')
(root/'.git/objects/info/alternates').write_text('/objects\\n')
git('checkout','-q','--detach',target)
shutil.copytree('/tools/registry','/home/test/.cargo/registry',symlinks=True)
shutil.copytree('/tools/npm-cache','/home/test/.npm/_cacache',symlinks=True)
Path('/home/test/.cargo/config.toml').write_text('[build]\\njobs=6\\n')
spec=importlib.util.spec_from_file_location('verification','/verify.py')
ver=importlib.util.module_from_spec(spec)
spec.loader.exec_module(ver)
ver.run(root,target,sys.argv[2:])
"""
