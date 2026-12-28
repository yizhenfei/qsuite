"""DevBox-only release authorization. Do not log the request or the child output."""

import hashlib
import json
import os
import re
import secrets
import signal
import threading
import stat
import subprocess
import sys
from pathlib import Path

GATE_TIMEOUT = 3600
FIELDS = ("release_id", "attempt", "prev_sha", "target_sha", "sha256", "schema", "as_of",
          "completed_at", "source", "config", "manifests", "objects", "file", "role", "preparation_id", "preparation_sha256")


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


def identify(value):
    return hashlib.sha256(canonical(value)).hexdigest()


def snapshot_id(doc):
    return identify({key: doc[key] for key in FIELDS})


def request(doc, action, stage, operation_id, instance):
    fixed = {key: doc[key] for key in FIELDS}
    return fixed | dict(snapshot_id=identify(fixed), action=action, stage=stage, operation_id=operation_id,
                        instance=instance, nonce=secrets.token_hex(16))


def checked_line(nonce, target):
    if not re.fullmatch("[0-9a-f]{32}", nonce) or not re.fullmatch("(?:[0-9a-f]{40}|[0-9a-f]{64})", target):
        raise ValueError("invalid pull receipt binding")
    return f"QSUITE_CHECKED:{nonce}:{target}"


def _invoke(fd, data, checked):
    # The gate may start SSH and local readers. A timeout must cancel their
    # process group even if the immediate child has exited but a pipe is open.
    def abort(signum, frame):
        raise InterruptedError("gate interrupted")

    handlers = {}
    if threading.current_thread() is threading.main_thread():
        for sig in (signal.SIGTERM, signal.SIGHUP, signal.SIGINT):
            handlers[sig] = signal.signal(sig, abort)
    env = os.environ.copy()
    env.pop("QSUITE_MIGRATION_START_PHASE", None)
    env.pop("QSUITE_MIGRATION_PULL_RECEIPT", None)
    if data["stage"] == "before_start":
        env["QSUITE_MIGRATION_START_PHASE"] = "pre_up" if checked else "pre_switch"
        if checked:
            env["QSUITE_MIGRATION_PULL_RECEIPT"] = checked
    try:
        with subprocess.Popen([f"/proc/self/fd/{fd}"], pass_fds=(fd,), start_new_session=True,
                              stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, env=env) as child:
            try:
                out, _ = child.communicate(canonical(data) + b"\n", timeout=GATE_TIMEOUT)
                return child.returncode, out
            finally:
                try:
                    os.killpg(child.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
    finally:
        for sig, handler in handlers.items():
            signal.signal(sig, handler)


class Gate:
    def __init__(self, identity=None):
        self.identity = identity

    def check(self, doc, action, stage, operation_id, instance, *, checked=None):
        path = Path(os.environ.get("QSUITE_MIGRATION_GATE", ""))
        if not path.is_absolute() or path.resolve(strict=True) != path:
            raise ValueError("QSUITE_MIGRATION_GATE requires a trusted absolute path")
        with path.open("rb") as f:
            st = os.fstat(f.fileno())
            if not stat.S_ISREG(st.st_mode) or st.st_uid not in (0, os.getuid()) or st.st_mode & 0o022:
                raise ValueError("untrusted migration gate file")
            identity = identify([st.st_dev, st.st_ino, st.st_ctime_ns, hashlib.file_digest(f, "sha256").hexdigest()])
            if self.identity is not None and identity != self.identity:
                raise ValueError("migration gate changed during operation")
            self.identity = identity
            data = request(doc, action, stage, operation_id, instance)
            if checked is not None:
                target = doc["prev_sha" if action == "rollback" else "target_sha"]
                _, _, suffix = checked.partition(":")
                nonce, _, _ = suffix.partition(":")
                if stage != "before_start" or checked != checked_line(nonce, target):
                    raise ValueError("wrong pull receipt")
            try:
                code, answer = _invoke(f.fileno(), data, checked)
            except (OSError, subprocess.SubprocessError):
                raise ValueError(f"migration gate failed at {stage}") from None
            if code or answer != f"{stage} {data['nonce']}\n".encode():
                raise ValueError(f"migration gate rejected {action} {stage}")
            return data["nonce"]


if __name__ == "__main__":
    try:
        stage, stamp, *receipt = sys.argv[1:]
        checked = receipt[0] if receipt else None
        doc = json.load(sys.stdin)
        if stamp == "-":
            gate = Gate(os.environ.get("QSUITE_MIGRATION_GATE_ID"))
            nonce = gate.check(doc["doc"], "rollback", stage, doc["rid"], doc["instance"], checked=checked)
            print(gate.identity, nonce)
        else:
            identity = Path(stamp)
            previous = None if stage == "before_stop" else json.loads(identity.read_bytes())
            gate = Gate(previous[0] if previous else None)
            if stage == "before_start":
                if doc["role"] != "final" or doc["preparation_id"] != previous[1]:
                    raise ValueError("wrong final snapshot")
            elif doc["role"] != "preparation" or (previous and previous[1] != snapshot_id(doc)):
                raise ValueError("wrong preparation snapshot")
            nonce = gate.check(doc, "deploy", stage, doc["release_id"], doc["source"], checked=checked)
            if stage == "before_stop":
                identity.write_bytes(canonical([gate.identity, snapshot_id(doc)]))
            if stage == "before_start":
                print(nonce)
    except (OSError, ValueError, TypeError, KeyError, IndexError):
        sys.exit("Migration authorization failed at " + sys.argv[1])
