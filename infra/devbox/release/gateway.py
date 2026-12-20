"""Forced command for the offline-control key. Never grants a shell or SFTP."""

import fcntl
import hashlib
import json
import os
import re
import shlex
import signal
import subprocess
import sys
import tarfile
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
CONFIG = json.loads((HERE / "gateway.json").read_text())
ROOT = Path("/data/qsuite")
PROBE = HERE / "collector.py"
SHORT = r"[0-9a-f]{12,64}"
MASTER_REPO = "qsuite"
WORKER_REPO = "qsuite-worker"
BASE = "qsuite-runtime-base:latest"
WORKER_BASE = "qsuite-worker-base:latest"
COMPOSE = CONFIG["compose_sha256"]


def require(value):
    if not value:
        raise SystemExit("Release transport denied")


def digest(data):
    return hashlib.sha256(data).hexdigest()


def binding():
    with (ROOT / ".release.lock").open("r") as f:
        try:
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            pass
        else:
            require(False)
    state = json.loads((ROOT / ".release-blocked.json").read_text())
    require(re.fullmatch("[a-f0-9]{48}", state.get("token") or ""))
    target = state["target"]
    require(re.fullmatch("[0-9a-f]{64}", target))
    require((ROOT / ".last_deployed_sha").read_text().strip() == state["previous"])
    return target


def probe(cmd):
    wire = sys.stdin.buffer.read(60000)
    if digest(wire) == CONFIG["collector_sha256"]:
        os.environ["SSH_ORIGINAL_COMMAND"] = cmd
        raise SystemExit(
            subprocess.run(
                ["/usr/bin/python3", "-I", "-B", PROBE],
                check=False,
                input=Path(CONFIG["token_file"]).read_bytes(),
            ).returncode
        )
    track = (HERE / "tracked.py").read_text()
    header = (str(len(track)) + "\n" + track).encode()
    require(wire.startswith(header))
    ids = json.loads(wire[len(header) :])
    require(
        isinstance(ids, list)
        and len(ids) <= 1500
        and all(type(i) == int and 0 < i < 2**63 for i in ids)
    )
    raise SystemExit(
        subprocess.run(
            ["/usr/bin/python3", "-I", "-B", HERE / "tracked.py"],
            check=False,
            input=json.dumps(ids).encode(),
            timeout=10,
        ).returncode
    )


def transfer(path, sha):
    require(not path.is_symlink())
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as out:
        tmp = Path(out.name)
        try:
            while chunk := sys.stdin.buffer.read(1048576):
                out.write(chunk)
                require(out.tell() < 512 * 1024**2)
            out.flush()
            with tarfile.open(tmp, "r:gz") as bundle:
                size = 0
                for member in bundle:
                    name = member.name.removeprefix("./")
                    require(not name.startswith("/") and ".." not in name.split("/"))
                    require(
                        member.isdir()
                        or (member.isfile() and name.startswith(("web/dist/", "bin/")))
                    )
                    size += member.size
                    require(size < 2 * 1024**3)
            require(binding() == sha)
            os.replace(tmp, path)
        finally:
            tmp.unlink(missing_ok=True)


def main(cmd):
    os.environ.clear()
    os.environ.update(
        HOME=CONFIG["production_home"], LANG="C.UTF-8", PATH="/usr/bin:/bin"
    )
    os.chdir("/")
    os.umask(0o077)
    signal.alarm(90)
    if cmd == "python3 -I -B -c " + shlex.quote((HERE / "control.py").read_text()):
        # Run only the installed copy, with the original JSON state/lock protocol.
        signal.alarm(0)
        os.execv("/usr/bin/python3", ["python3", "-I", "-B", str(HERE / "control.py")])
    if cmd == "python3 -I -B -c " + shlex.quote((HERE / "backup_verify.py").read_text()):
        signal.alarm(300)
        os.execv("/usr/bin/python3", ["python3", "-I", "-B", str(HERE / "backup_verify.py")])
    if cmd == "python3 -I -B -c " + shlex.quote(
        "import sys; exec(sys.stdin.read(int(sys.stdin.readline())))"
    ):
        probe(cmd)
    require(
        cmd.startswith(
            (
                "bash -s -- ",
                "docker image inspect ",
                "qsuite-upload ",
                "gunzip | docker load",
            )
        )
    )
    target = binding()
    signal.alarm(1800)
    if cmd == "qsuite-upload compose":
        incoming = sys.stdin.buffer.read(500000)
        require(
            digest(incoming)
            == COMPOSE
            == digest((ROOT / "docker-compose.yml").read_bytes())
        )
        return
    require(digest((ROOT / "docker-compose.yml").read_bytes()) == COMPOSE)
    if cmd == "docker image inspect registry:2 >/dev/null 2>&1":
        raise SystemExit(
            subprocess.run(
                ["/usr/bin/docker", "image", "inspect", "registry:2"],
                check=False,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            ).returncode
        )
    if cmd == "gunzip | docker load":
        loader = subprocess.Popen(
            ["/usr/bin/docker", "image", "load"], stdin=subprocess.PIPE
        )
        try:
            import gzip
            import shutil

            with gzip.GzipFile(fileobj=sys.stdin.buffer) as stream:
                shutil.copyfileobj(stream, loader.stdin)
            loader.stdin.close()
            raise SystemExit(loader.wait())
        finally:
            if loader.poll() is None:
                loader.kill()
                loader.wait()
    if match := re.fullmatch("qsuite-upload payload (" + SHORT + ")", cmd):
        rev = match[1]
        require(target.startswith(rev))
        transfer(Path("/tmp/qsuite-payload-" + rev + ".tar.gz"), target)
        return
    require(cmd.startswith("bash -s -- "))
    args = cmd[len("bash -s -- ") :].split(" ")
    if args == [str(ROOT)]:
        mode = "REGISTRY_PREP"
    elif args == [WORKER_BASE, WORKER_REPO]:
        mode = "CHECK_WORKER_BASE"
    else:
        if len(args) == 4 and args[0] == str(ROOT) and args[2] == MASTER_REPO and args[3] == WORKER_REPO:
            mode = "RESTART"
            rev = args[1]
        elif (
            len(args) == 7
            and args[1] == MASTER_REPO
            and args[2] == WORKER_REPO
            and args[3] == BASE
            and args[4] == WORKER_BASE
            and args[5] in ("0", "1")
            and args[6] == "qsuite-worker-local:" + args[0]
        ):
            mode = "PACK"
            rev = args[0]
        elif (
            len(args) == 7
            and args[0] == "qsuite-local:" + args[2]
            and args[1] == "qsuite-worker-local:" + args[2]
            and args[3] == MASTER_REPO
            and args[4] == WORKER_REPO
            and args[5] == BASE
            and args[6] == WORKER_BASE
        ):
            mode = "FULL"
            rev = args[2]
        else:
            require(False)
        require(re.fullmatch(SHORT, rev) and target.startswith(rev))
    script = HERE / ("REMOTE_" + mode + ".sh")
    require(sys.stdin.buffer.read(150000) == script.read_bytes())
    require(binding() == target)
    os.execv("/bin/bash", ["bash", str(script), *args])


if __name__ == "__main__":
    try:
        main(os.environ.get("SSH_ORIGINAL_COMMAND", ""))
    except (
        KeyError,
        TypeError,
        ValueError,
        OSError,
        subprocess.SubprocessError,
        tarfile.TarError,
    ):
        raise SystemExit("Release transport unavailable or denied") from None
