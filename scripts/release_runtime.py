import json
import os
import re
import secrets
import shlex
import subprocess
import sys
from contextlib import contextmanager
from pathlib import Path

SSH = [
    "ssh",
    "-T",
    "-o",
    "BatchMode=yes",
    "-o",
    "ConnectTimeout=8",
    "-o",
    "ServerAliveInterval=10",
    "-o",
    "ServerAliveCountMax=3",
    "aliyun",
]
REMOTE = r"""
import fcntl,json,os,re,secrets,subprocess,sys
from pathlib import Path
root=Path('/data/qsuite')
block=root/'.release-blocked.json'
def run(args):
    return subprocess.check_output(args,text=True,timeout=15).strip()
def state():
    sha=(root/'.last_deployed_sha').read_text().strip()
    if not re.fullmatch('[0-9a-f]{7,64}',sha): raise ValueError('invalid deployed revision')
    image=run(['docker','inspect','--format','{{.Image}}','qsuited'])
    running=run(['docker','inspect','--format','{{.State.Running}}','qsuited'])=='true'
    try: expected=run(['docker','image','inspect','--format','{{.Id}}','127.0.0.1:5000/qsuite:'+sha])
    except subprocess.SubprocessError: expected=None
    data=json.loads(block.read_text()) if block.exists() else {}
    return dict(sha=sha,image_matches=running and image==expected,blocked=bool(data),blocked_target=data.get('target'),block_id=data.get('block_id'))
def reply(data):
    print(json.dumps(data),flush=True)
def matches(sha,target): return target.startswith(sha)
def save(data):
    tmp=block.with_suffix('.tmp')
    fd=os.open(tmp,os.O_WRONLY|os.O_CREAT|os.O_TRUNC,0o600)
    os.fchmod(fd,0o600)
    with os.fdopen(fd,'w') as stream: stream.write(json.dumps(data))
    tmp.replace(block)
try:
    request=json.loads(sys.stdin.readline())
    lockpath=root/'.release.lock'
    if request['op']=='state' and not lockpath.exists():
        reply(dict(state(),busy=False));sys.exit()
    lock=lockpath.open('r' if request['op']=='state' else 'a')
    try:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        if request['op']=='guard': raise ValueError('release owner disconnected')
    except BlockingIOError:
        if request['op']=='guard':
            data=json.loads(block.read_text())
            current=state()
            if data.get('token')!=request.get('token') or data.get('target')!=request.get('target') or data.get('previous')!=request.get('previous') or current['sha']!=request['previous'] or not current['image_matches']: raise ValueError('release lock changed')
            reply(dict(ok=True));sys.exit()
        if request['op']=='state': reply(dict(state(),busy=True));sys.exit()
        raise ValueError('release busy')
    current=state()
    if request['op']=='state': reply(dict(current,busy=False));sys.exit()
    target=request['target']
    if not re.fullmatch('[0-9a-f]{40}|[0-9a-f]{64}',target): raise ValueError('invalid target')
    if request['op']=='clear':
        if not current['blocked'] or current['blocked_target']!=target or current['block_id']!=request['block_id']: raise ValueError('stale release block')
        data=json.loads(block.read_text())
        if not current['image_matches'] or (current['sha']!=data.get('previous') and not matches(current['sha'],target)): raise ValueError('production drifted while paused')
        block.unlink();reply(dict(ok=True));sys.exit()
    if request['op']=='pause':
        if not matches(current['sha'],target): raise ValueError('production version changed')
        if not current['blocked']: save(dict(target=target,previous=current['sha'],block_id=secrets.token_hex(16),token=None))
        reply(state());sys.exit()
    if current['blocked'] or current['sha']!=request['previous'] or not current['image_matches']: raise ValueError('production state changed or blocked')
    token=request['token']
    reply(dict(ready=True))
    for line in sys.stdin:
        action=json.loads(line)['op']
        if action=='start':
            if state()!=current: raise ValueError('production changed before deployment')
            save(dict(target=target,previous=current['sha'],token=token,block_id=secrets.token_hex(16)))
            reply(dict(started=True))
        elif action=='complete':
            data=json.loads(block.read_text())
            latest=state()
            if data.get('token')!=token or data.get('target')!=target or not matches(latest['sha'],target) or not latest['image_matches']: raise ValueError('release completion mismatch')
            block.unlink();reply(dict(complete=True));break
        elif action=='block': reply(dict(blocked=True));break
        else: raise ValueError('invalid release command')
except Exception:
    reply(dict(error='release state unavailable, busy, changed or blocked'))
    sys.exit(1)
"""


def _sha(target):
    if not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", target):
        raise ValueError("Expected a full target commit")


def _command():
    return [*SSH, "python3 -I -B -c " + shlex.quote(REMOTE)]


def clean_environment():
    allowed = {
        "PATH",
        "HOME",
        "USER",
        "LOGNAME",
        "TMPDIR",
        "LANG",
        "LC_ALL",
        "SSH_AUTH_SOCK",
        "DOCKER_HOST",
        "DOCKER_CONTEXT",
        "DOCKER_CONFIG",
        "SSL_CERT_FILE",
        "SSL_CERT_DIR",
    }
    return {key: value for key, value in os.environ.items() if key in allowed}


def _single(request):
    result = subprocess.run(
        _command(),
        input=json.dumps(request) + "\n",
        text=True,
        capture_output=True,
        check=True,
        timeout=40,
        env=clean_environment(),
    )
    data = json.loads(result.stdout)
    if data.get("error"):
        raise RuntimeError(data["error"])
    return data


def deployed_state():
    return _single({"op": "state"})


def pause_current(target):
    _sha(target)
    return _single({"op": "pause", "target": target})


def clear_block(expected_target, block_id):
    _sha(expected_target)
    if not re.fullmatch(r"[0-9a-f]{32}", block_id):
        raise ValueError("Invalid block identity")
    return _single({"op": "clear", "target": expected_target, "block_id": block_id})


class Release:
    def __init__(self, process, previous, target):
        self.process, self.previous, self.target = process, previous, target
        self.token = secrets.token_hex(24)
        self.started = False

    def exchange(self, message):
        import select

        self.process.stdin.write(json.dumps(message) + "\n")
        self.process.stdin.flush()
        if not select.select([self.process.stdout], [], [], 40)[0]:
            raise TimeoutError("Release control connection timed out")
        data = json.loads(self.process.stdout.readline())
        if data.get("error"):
            raise RuntimeError(data["error"])
        return data

    def deploy(self, worktree, full_image=False):
        path = Path(worktree).resolve()
        head = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=path, text=True).strip()
        dirty = subprocess.check_output(["git", "status", "--porcelain"], cwd=path, text=True)
        if head != self.target or dirty:
            raise RuntimeError("Release requires the exact clean candidate")
        if self.started:
            raise RuntimeError("Deployment already started")
        self.exchange({"op": "start"})
        self.started = True
        args = [
            "bash",
            str(path / "scripts/deploy-prod.sh"),
            "--release-sha",
            self.target,
            "--expected-previous",
            self.previous,
            "--skip-local-cli",
        ]
        if full_image:
            args.append("--full-image")
        env = clean_environment()
        env["QSUITE_RELEASE_TOKEN"] = self.token
        env["QSUITE_RELEASE_PYTHON"] = sys.executable
        subprocess.run(args, cwd=path, env=env, check=True, stdout=sys.stderr)

    def complete(self):
        if not self.started:
            raise RuntimeError("Deployment has not started")
        self.exchange({"op": "complete"})

    def block(self, reason):
        if self.started:
            self.exchange({"op": "block"})


@contextmanager
def release_lock(expected_previous, target_sha):
    _sha(target_sha)
    if not re.fullmatch(r"[0-9a-f]{7,64}", expected_previous):
        raise ValueError("Invalid previous version")
    process = subprocess.Popen(
        _command(),
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        text=True,
        env=clean_environment(),
    )
    release = Release(process, expected_previous, target_sha)
    try:
        release.exchange(
            {"op": "lock", "previous": expected_previous, "target": target_sha, "token": release.token}
        )
        yield release
    finally:
        process.stdin.close()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.terminate()
            process.wait(timeout=5)


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["guard"])
    parser.add_argument("--target", required=True)
    parser.add_argument("--previous", required=True)
    args = parser.parse_args()
    _sha(args.target)
    token = sys.stdin.read(100).strip()
    if not re.fullmatch(r"[0-9a-f]{48}", token):
        raise SystemExit("Missing release lock")
    _single({"op": "guard", "target": args.target, "previous": args.previous, "token": token})
