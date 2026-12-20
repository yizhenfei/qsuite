"""One request, pinned production entry, private Git state. No free-form commands."""

import contextlib
import fcntl
import io
import json
import os
import subprocess
import sys
from pathlib import Path

P = Path(__file__).resolve().parent
sys.path[:0] = [str(P), str(P.parent / "scripts")]
from config import pins
from policy import active, body_ok, need, validate

pins()
import isolated
import release_manager as rm
import release_runtime as rt
from config import CONFIG, preflight

D = Path(CONFIG["release_home"])
rm.REPO = CONFIG["repo"]
rm.ROOT = D / "repo"
rm.FLOW = rm.ROOT / "scripts/gh-issue-flow.sh"
rm.release_verification.run = isolated.run
# The collector obtains the token on the production host. Never send local credentials.
rm.release_recovery.sre_inspect.client_token = lambda: ""
# The repository nests a second check under the deployment lock. It needs the
# same read-only credential directory and the local proxy for origin and CI.
clean = rt.clean_environment


def scoped():
    allowed = (
        "HTTPS_PROXY",
        "HTTP_PROXY",
        "NO_PROXY",
        "GH_CONFIG_DIR",
        "GH_PROMPT_DISABLED",
        "GH_NO_UPDATE_NOTIFIER",
        "GIT_CONFIG_GLOBAL",
        "GIT_CONFIG_NOSYSTEM",
        "GIT_TERMINAL_PROMPT",
    )
    return clean() | {k: os.environ[k] for k in allowed if k in os.environ}


rt.clean_environment = scoped


def handle(request):
    args = request["args"]
    body = request["body"]
    validate(args)
    if args not in (["observe"], ["check"]):
        creds = Path(os.environ["CREDENTIALS_DIRECTORY"])
        active(json.loads((creds / "release.json").read_text()), request["marker"])
    if "--body-file" in args:
        body_ok(body)
    else:
        need(not body)
    if args[0] == "run":
        preflight(args[3])
        # Only this interpreter accepts the two exact nested scripts. It rechecks the
        # full candidate with the repository version before invoking either one.
        sys.executable = str(P / "guard-python")
    sys.argv = ["release_manager.py", *args]
    sys.stdin = io.StringIO(body)
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        rm.cli()
    return json.loads(out.getvalue())


def main():
    data = json.loads(sys.stdin.buffer.readline(95000))
    with (D / "operation.lock").open("a") as f:
        if data.get("args") != ["observe"]:
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return handle(data)


if __name__ == "__main__":
    try:
        result = main()
    except BlockingIOError:
        result = {"status": "busy"}
    except (
        KeyError,
        IndexError,
        TypeError,
        ValueError,
        RuntimeError,
        OSError,
        subprocess.SubprocessError,
    ) as error:
        result = {"status": "denied", "reason": type(error).__name__}
    print(json.dumps(result, ensure_ascii=False))
