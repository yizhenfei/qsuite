#!/usr/bin/env python3
"""Local qsuited handoff. No SSH, registry writes, retries of mutations or automatic rollback."""

import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import select
import signal
import stat
import subprocess
import sys
import time

SERVICE = "qsuited"
HOME = "/data/qsuite"
COMMAND = ["qsuited", "--config", HOME + "/qsuited.toml"]
LABEL = "com.docker.compose."
SHA = re.compile("[0-9a-f]{64}")
WINDOW = 120
PROOF_SECONDS = 60
NEVER = "0001-01-01T00:00:00Z"
DB = Path("db/qsuite.db")
WAL = DB.with_suffix(".db-wal")
SHM = DB.with_suffix(".db-shm")


class Halt(Exception):
    pass


def require(ok, message):
    if not ok:
        raise Halt(message)


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def unique_object(pairs):
    obj = dict(pairs)
    require(len(obj) == len(pairs), "duplicate JSON field")
    return obj


def emit(data):
    print(json.dumps(data, separators=(",", ":")), flush=True)


def docker(*args, data=None, timeout=30):
    result = subprocess.run(["docker", *args], input=data if data is not None else b"",
                            capture_output=True, timeout=timeout)
    require(result.returncode == 0, f"docker {args[0]} failed")
    return result.stdout


def inspect(subject):
    return json.loads(docker("container", "inspect", subject))[0]


def members(project, service=SERVICE):
    return docker("ps", "-aq", "--no-trunc", "--filter", f"label={LABEL}project={project}",
                  "--filter", f"label={LABEL}service={service}").decode().split()


def identity(container):
    state = container["State"]
    labels = container["Config"]["Labels"]
    host = container["HostConfig"]
    require(not state["Error"] and not state["OOMKilled"] and not state["Dead"], "abnormal container")
    return {
        "id": container["Id"], "name": container["Name"].removeprefix("/"),
        "image_id": container["Image"], "project": labels[LABEL + "project"],
        "service": labels[LABEL + "service"], "network": host["NetworkMode"],
        "restart": host["RestartPolicy"]["Name"], "restarts": container["RestartCount"],
        "state": state["Status"], "started_at": state["StartedAt"],
        "finished_at": state["FinishedAt"], "exit_code": state["ExitCode"],
    }


def daemon(subject, name, project, image_id, network):
    container = inspect(subject)
    info = identity(container)
    require(info["id"] == subject and info["name"] == name and info["image_id"] == image_id
            and info["project"] == project and info["service"] == SERVICE
            and info["network"] == network and members(project) == [subject],
            "daemon identity or Compose membership mismatch")
    require(container["Config"]["Cmd"] == COMMAND, "unexpected daemon command")
    require(list(container["NetworkSettings"]["Networks"]) == [network], "unexpected attachment")
    mounts = container["Mounts"]
    data = [m for m in mounts if m["Destination"] == HOME or m["Destination"].startswith(HOME + "/")]
    require(len(data) == 1 and data[0]["Type"] == "bind" and data[0]["RW"]
            and data[0]["Source"] == str(Path.cwd()), "expected a single writable directory bind")
    info["mounts"] = sorted([[m["Type"], m["Source"], m["Destination"], m["RW"]] for m in mounts])
    info["ports"] = container["HostConfig"]["PortBindings"]
    info["control"] = "QSUITE_LOCAL_CONTROL=1" in container["Config"]["Env"]
    return info


def file_stamp(path):
    meta = path.lstat()
    require(stat.S_ISREG(meta.st_mode) and meta.st_nlink == 1, "unexpected configuration link")
    return dict(sha256=digest(path.read_bytes()), dev=meta.st_dev, ino=meta.st_ino,
                uid=meta.st_uid, gid=meta.st_gid, mode=stat.S_IMODE(meta.st_mode))


def canonical(doc):
    return json.dumps(doc, sort_keys=True, separators=(",", ":")).encode()


def db_version(meta):
    require(stat.S_ISREG(meta.st_mode) and meta.st_nlink == 1, "invalid database link")
    identity = dict(dev=meta.st_dev, gid=meta.st_gid, ino=meta.st_ino, mode=stat.S_IMODE(meta.st_mode),
                    size=meta.st_size, uid=meta.st_uid)
    return dict(identity=identity, mtime_ns=meta.st_mtime_ns)


def optional_version(path):
    try:
        return db_version(path.lstat())
    except FileNotFoundError:
        return None


def db_files():
    require(stat.S_ISDIR(DB.parent.lstat().st_mode), "expected database directory")
    main = db_version(DB.lstat())
    wal = optional_version(WAL)
    shm = optional_version(SHM)
    require((wal is None) == (shm is None) and main["identity"]["size"], "incomplete database")
    return dict(main=main, main_ctime_ns=DB.lstat().st_ctime_ns, shm=shm and shm["identity"], wal=wal)


def file_digest(path, version):
    h = hashlib.sha256()
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as f:
        initial = os.fstat(f.fileno())
        require(db_version(initial) == version, "database file changed")
        if path == SHM:
            header = f.read(120)
            require(len(header) == 120, "short WAL index")
            # SQLite read marks (100..120) may change during a read-only probe.
            h.update(header[:100])
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
        final = os.fstat(f.fileno())
        require(db_version(final) == version and initial.st_ctime_ns == final.st_ctime_ns,
                "database file changed while hashing")
    return h.hexdigest()


def snapshot():
    """Called under the operator's exclusive stop, before any offline SQLite connection."""
    lock = Path("qsuited.lock")
    fd = None
    try:
        if os.path.lexists(lock):
            fd = os.open(lock, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        files = db_files()
        database = dict(files=files, main_sha256=file_digest(DB, files["main"]),
                        wal_sha256=files["wal"] and file_digest(WAL, files["wal"]))
        require(files == db_files(), "offline files changed")
        return dict(database=database, database_sha256=digest(canonical(database)))
    finally:
        if fd is not None:
            os.close(fd)


def database_matches(record):
    seal = record["probe"]["seal"]
    require(digest(canonical(seal["database"])) == seal["database_sha256"] == record["database_sha256"],
            "wrong database seal")
    shm = optional_version(SHM)
    require((shm and file_digest(SHM, shm)) == seal["shm_sha256"]
            and db_files() == seal["database"]["files"], "database changed after preparation")
    wal_change = shm and WAL.lstat().st_ctime_ns
    if record["phase"] in {"armed", "retained"}:
        require(wal_change == seal["wal_ctime_ns"], "WAL changed during create")
    elif record["phase"] == "created" and wal_change != seal["wal_ctime_ns"]:
        # A root offline probe may fchown the WAL. Recheck the original
        # bytes before opening a challenge, never during its 120 seconds.
        require(file_digest(WAL, seal["database"]["files"]["wal"]) == seal["database"]["wal_sha256"]
                and wal_change == WAL.lstat().st_ctime_ns, "WAL changed before challenge")
    return wal_change


def config_matches(record, armed):
    config = Path("qsuited.toml")
    saved = Path("qsuited.toml.normal")
    require(file_stamp(saved if armed else config) == record["original"], "original configuration changed")
    if armed:
        require(file_stamp(config) == record["temporary"], "temporary configuration changed")
        stamp = record["original"]
        prefix = b"maintenance = true\n# original " + json.dumps(
            {key: stamp[key] for key in ("sha256", "dev", "ino", "uid", "gid", "mode")},
            separators=(",", ":")).encode() + b"\n"
        seal = None if record["phase"] in {"draining", "stopped"} else record["probe"]["seal"]
        prefix += b"# database " + canonical(seal) + b"\n"
        require(config.read_bytes() == prefix + saved.read_bytes()
                and all(record["temporary"][k] == stamp[k] for k in ("uid", "gid", "mode")),
                "unexpected temporary configuration delta")
    else:
        require(not os.path.lexists(saved), "interlock still present")


def verify_private(fd):
    m = os.fstat(fd)
    require(stat.S_ISREG(m.st_mode) and m.st_uid == os.geteuid() and
            stat.S_IMODE(m.st_mode) == 0o600 and m.st_nlink == 1, "expected private evidence")


def secured(path, flags=os.O_RDONLY):
    fd = os.open(path, flags | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    verify_private(fd)
    return fd


class Journal:
    """One append-only handoff per record. Lock across approval, never resume a start attempt."""

    def __init__(self, path, create):
        self.path = path
        flags = os.O_RDWR | os.O_APPEND
        self.fd = secured(path, flags | (os.O_CREAT | os.O_EXCL if create else 0))
        fcntl.flock(self.fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        self.raw = path.read_bytes()
        require(create or self.raw.endswith(b"\n"), "incomplete handoff record")
        self.record = {}
        for line in self.raw.splitlines():
            self.record = json.loads(line, object_pairs_hook=unique_object)
            require(isinstance(self.record, dict), "invalid journal entry")
        if create:
            parent = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
            os.fsync(parent)
            os.close(parent)
        self.attempted = None

    def unchanged(self):
        verify_private(self.fd)
        require(os.path.samestat(self.path.lstat(), os.fstat(self.fd))
                and self.raw == self.path.read_bytes(), "handoff record changed")

    def log(self, phase, **fields):
        self.unchanged()
        self.record.update(phase=phase, **fields)
        line = (json.dumps(self.record, sort_keys=True, separators=(",", ":")) + "\n").encode()
        require(os.write(self.fd, line) == len(line), "short handoff record write")
        os.fsync(self.fd)
        self.raw += line
        self.unchanged()

    def result(self):
        return {**self.record, "record_sha256": digest(self.raw)}


def retirement(args, record):
    require(args.action in {"status", "verify", "rebind", "drain", "inspect"} and args.retirement
            and args.retirement_sha256, "retirement is not authorized for this phase")
    with os.fdopen(secured(args.retirement), "rb") as f:
        raw = f.read()
    require(digest(raw) == args.retirement_sha256, "unverified retirement")
    cert = json.loads(raw, object_pairs_hook=unique_object)
    old = record["old"]
    require(cert["action"] == "retired" and cert["old_id"] == old["id"]
            and cert["old_image_id"] == old["image_id"] and cert["old_project"] == old["project"]
            and cert["new_id"] == record["new"]["id"]
            and isinstance(cert["authorization"], str) and cert["authorization"].strip()
            and SHA.fullmatch(cert["evidence_sha256"]), "retirement identity mismatch")
    require(not members(old["project"])
            and not docker("ps", "-aq", "--filter", "id=" + old["id"]).strip()
            and not docker("ps", "-aq", "--filter", "name=^/" + old["name"] + "$").strip(),
            "retired ID, name or original Compose service still occupied")


def check_others(args, r):
    old = r["old"]
    if getattr(args, "retirement", None) or getattr(args, "retirement_sha256", None):
        retirement(args, r)
    else:
        require(daemon(old["id"], old["name"], old["project"], old["image_id"], old["network"]) == old,
                "retained daemon changed")
    reg = r["registry"]
    require(identity(inspect(reg["id"])) == reg
            and members(reg["project"], "registry") == [reg["id"]], "registry changed")
    require(json.loads(docker("network", "inspect", old["network"]))[0]["Id"] == r["network_id"],
            "network changed")


def current(args, r, **changes):
    check_others(args, r)
    expected = {**r["new"], **changes}
    info = daemon(expected["id"], SERVICE, expected["project"], expected["image_id"], expected["network"])
    require(info == expected, "target container, policy or boot changed")
    return info


def create(args, journal):
    require(SHA.fullmatch(args.database_sha256), "expected pinned database digest")
    require(re.fullmatch("[a-z0-9][a-z0-9_-]*", args.project) and args.project != args.old_project,
            "need an independent project")
    require(not docker("ps", "-aq", "--filter", f"label={LABEL}project={args.project}").strip(),
            "target project occupied")
    old = daemon(args.old_id, SERVICE, args.old_project, args.old_image_id, args.network)
    require(old["state"] == "exited" and old["restart"] == "no" and old["exit_code"] == 0
            and old["started_at"] == args.old_started_at != NEVER and old["finished_at"] != NEVER,
            "old daemon must already be cleanly stopped and restart disabled")
    registry = identity(inspect(args.registry_id))
    require(registry["id"] == args.registry_id and registry["project"] == args.old_project
            and registry["service"] == "registry" and registry["network"] == args.network
            and registry["state"] == "running" and members(args.old_project, "registry") == [args.registry_id],
            "unexpected registry")
    network_id = json.loads(docker("network", "inspect", args.network))[0]["Id"]
    require(not args.image.startswith("-") and not args.image.endswith(":latest")
            and json.loads(docker("image", "inspect", args.image))[0]["Id"] == args.image_id,
            "need the pinned local image")
    original = file_stamp(Path("qsuited.toml"))
    require(original["sha256"] == args.config_sha256 and not os.path.lexists("qsuited.toml.normal"),
            "unexpected configuration or previous handoff")
    base = json.loads(docker("compose", "-f", "docker-compose.yml", "config", "--format", "json"))
    require(base["name"] == args.old_project and base["services"][SERVICE]["restart"] == args.restart,
            "unexpected original project or restart policy")
    # Use the unchanged base spec and keep registry under its existing project.
    overlay = json.dumps({
        "services": {SERVICE: {"image": args.image, "restart": "no",
                               "environment": {"QSUITE_LOCAL_CONTROL": "1"}}},
        "networks": {"default": {"external": True, "name": args.network}},
    }).encode()
    compose = ["compose", "-p", args.project, "-f", "docker-compose.yml", "-f", "-"]
    rendered = json.loads(docker(*compose, "config", "--format", "json", data=overlay))
    service = rendered["services"][SERVICE]
    require(rendered["name"] == args.project and service["restart"] == "no" and service["command"] == COMMAND
            and service["container_name"] == SERVICE and service["image"] == args.image
            and service["environment"]["QSUITE_LOCAL_CONTROL"] == "1"
            and rendered["networks"]["default"]["external"]
            and rendered["networks"]["default"]["name"] == args.network, "invalid Compose overlay")
    kept = SERVICE + "-retained-" + args.old_id
    journal.log("before_prepare", old=old, retained_name=kept, registry=registry, network_id=network_id,
                project=args.project, image=args.image, image_id=args.image_id, build_id=args.build_id,
                original=original, restart=args.restart, database_sha256=args.database_sha256)
    r = journal.record
    check_others(args, r)
    probe = json.loads(docker("run", "--rm", "--network", "none", "--pull", "never",
                              "--mount", f"type=bind,src={Path.cwd()},dst={HOME}",
                              "--entrypoint", "qsuited", args.image_id, *COMMAND[1:],
                              "maintenance", "prepare", "--build-id", args.build_id,
                              "--database-sha256", args.database_sha256, timeout=3600))
    require(probe["original"] == original and probe["armed"] is True
            and probe["build_id"] == args.build_id and probe["protocol_version"] == 50
            and probe["schemas"]["jobs"] == 26 and probe["schemas"]["factor"] == 39,
            "unexpected dependency probe")
    journal.log("armed", temporary=file_stamp(Path("qsuited.toml")), probe=probe)
    database_matches(r)
    config_matches(r, True)
    check_others(args, r)
    docker("rename", old["id"], kept)
    journal.log("retained", old={**old, "name": kept})
    check_others(args, r)
    docker(*compose, "up", "--no-start", "--no-deps", "--no-recreate", "--no-build",
           "--pull", "never", SERVICE, data=overlay)
    target = daemon(inspect(SERVICE)["Id"], SERVICE, args.project, args.image_id, args.network)
    require(target["state"] == "created" and target["started_at"] == target["finished_at"] == NEVER
            and target["restarts"] == 0 and target["restart"] == "no" and target["control"]
            and target["ports"] == old["ports"] and target["mounts"] == old["mounts"],
            "unsafe target or already started")
    check_others(args, r)
    config_matches(r, True)
    database_matches(r)
    journal.log("created", new=target)


def expired(_sig, _frame):
    raise Halt("start approval timed out")


def approve(journal):
    journal.log("awaiting_approval", nonce=secrets.token_hex(24))
    challenge = {"id": journal.record["new"]["id"], "record_sha256": digest(journal.raw),
                 "nonce": journal.record["nonce"]}
    signal.signal(signal.SIGALRM, expired)
    deadline = time.monotonic() + WINDOW
    signal.setitimer(signal.ITIMER_REAL, WINDOW)
    emit(challenge)
    line = bytearray()
    while b"\n" not in line:
        wait = deadline - time.monotonic()
        require(wait > 0 and select.select([0], [], [], wait)[0], "approval timed out")
        chunk = os.read(0, 4096)
        require(chunk and len(line) + len(chunk) <= 4096, "approval missing or too long")
        line.extend(chunk)
    require(line.count(b"\n") == 1 and line.endswith(b"\n"), "expected one approval line")
    response = json.loads(line, object_pairs_hook=unique_object)
    require(isinstance(response, dict), "invalid approval")
    authorization = response.get("authorization")
    require(isinstance(authorization, str) and re.fullmatch(r"[a-zA-Z0-9._-]{1,128}", authorization)
            and response.get("approved") is True
            and response == dict(challenge, approved=True, authorization=authorization),
            "invalid or denied start approval")
    return deadline, authorization


def local(r, *command, data=None):
    timeout = 3610 if command == ("status", "--issue-for", "activate") else 30
    return json.loads(docker("exec", "-i", r["new"]["id"], *COMMAND, "maintenance",
                             *command, data=data, timeout=timeout))


def probe_local(r, *, bind=False):
    status = local(r, "status")
    require(all(status[k] == r["probe"][k] for k in ("build_id", "protocol_version", "schemas", "original"))
            and status["instance_id"] and (bind or status["instance_id"] == r["instance_id"]),
            "local boot or dependencies changed")
    config_matches(r, status["armed"])
    if status["state"] == "held":
        require(status["armed"] and status["database_sha256"] == r["database_sha256"], "wrong held baseline")
        database_matches(r)
    expected = (r["temporary" if status["armed"] else "original"]["sha256"]
                if bind else r["boot_config_sha256"])
    require(status["loaded_sha256"] == expected, "daemon did not load the expected configuration")
    return status


def health(r):
    payload = json.loads(docker("exec", r["new"]["id"], "curl", "--noproxy", "*", "-fsS",
                               "--max-time", "3", "http://127.0.0.1:7878/api/health"))
    require(payload["status"] == "ok" and payload["build_id"] == r["build_id"]
            and payload["protocol_version"] == r["probe"]["protocol_version"], "business health mismatch")


def start(args, journal):
    r = journal.record
    require(r["phase"] == "created" and args.id == r["new"]["id"] and args.record_sha256 == digest(journal.raw),
            "not this unstarted handoff")
    new = r["new"]
    require(new["state"] == "created" and new["started_at"] == new["finished_at"] == NEVER
            and new["restarts"] == 0 and new["control"] and new["restart"] == "no"
            and "instance_id" not in r, "missing never-started evidence")
    current(args, r)
    config_matches(r, True)
    wal_change = database_matches(r)
    try:
        deadline, authorization = approve(journal)
        current(args, r)
        config_matches(r, True)
        require(database_matches(r) == wal_change, "WAL changed during approval")
        journal.unchanged()
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
    require(time.monotonic() < deadline, "approval expired during final checks")
    journal.attempted = "start"
    docker("start", args.id)
    journal.log("start_sent", authorization=authorization)
    info = identity(inspect(args.id))
    require(info["started_at"] != NEVER, "missing start generation")
    new = current(args, r, state="running", started_at=info["started_at"])
    journal.log("started", new=new)
    status = probe_local(r, bind=True)
    require(status["state"] == "held" and status["armed"], "expected held boot")
    current(args, r)
    journal.log("held", instance_id=status["instance_id"], daemon_started_at=status["started_at"],
                boot_config_sha256=status["loaded_sha256"])


def observe(args):
    """Read only. Use a pinned complete prefix even if the last append was torn."""
    with os.fdopen(secured(args.record), "rb") as f:
        raw = f.read()
    hashed = hashlib.sha256()
    pinned = last = None
    complete = True
    for line in raw.splitlines(keepends=True):
        if not line.endswith(b"\n"):
            complete = False
            break
        hashed.update(line)
        last = json.loads(line, object_pairs_hook=unique_object)
        if hashed.hexdigest() == args.record_sha256:
            pinned = last
    require(pinned and pinned["new"]["id"] == args.id == last["new"]["id"], "wrong inspection prefix or CID")
    check_others(args, pinned)
    target = pinned["new"]
    actual = daemon(args.id, SERVICE, target["project"], target["image_id"], target["network"])
    require(all(target[k] == actual[k] for k in ("ports", "mounts", "control")), "inspection target changed")
    observed = None
    if actual["state"] == "running":
        try:
            observed = local(pinned, "status")
        except (Halt, OSError, ValueError, subprocess.SubprocessError):
            pass  # A dead control socket is not evidence that activation did not happen.
    disk = "unverified"
    try:
        config_matches(pinned, False)
        disk = "original"
    except (OSError, Halt):
        try:
            config_matches(pinned, True)
            disk = "temporary"
        except (OSError, Halt):
            pass
    require(actual == daemon(args.id, SERVICE, target["project"], target["image_id"], target["network"])
            and raw == args.record.read_bytes(), "state changed during inspection")
    return dict(observation_only=True, complete=complete, last_phase=last["phase"],
                recorded_start=last["new"]["started_at"], recorded_instance=last.get("instance_id"),
                observed_config=disk, observed_container=actual, observed_status=observed, record_sha256=digest(raw))


def update_policy(args, journal, policy):
    r = journal.record
    current(args, r)
    journal.log("restart_intent", requested_restart=policy, operation=args.action)
    current(args, r)
    if args.action == "finish":
        check_active(args, r, armed=False)
    journal.unchanged()
    journal.attempted = "restart"
    docker("update", "--restart=" + policy, r["new"]["id"])
    return current(args, r, restart=policy)


def check_active(args, r, *, armed):
    after = probe_local(r)
    require(after["state"] == "active" and after["armed"] == armed, "unexpected activation state")
    health(r)
    current(args, r)


def operation(args, journal):
    r = journal.record
    action = args.action
    if r["phase"] in {"activate_intent", "finish_intent", "drain_intent", "restart_intent",
                      "configuration_restored", "policy_updated", "draining"}:
        journal.attempted = "restart" if r["phase"] == "restart_intent" else r["operation"]
        raise Halt("unconfirmed transition, inspect without retrying")
    require(r["phase"] in {"held", "active", "finished", "verified", "rebound"}, "incomplete handoff")
    new = r["new"]
    if args.retirement or args.retirement_sha256:
        require(r["phase"] in {"verified", "rebound"}, "cannot retire before verification")
    if action == "rebind":
        require(r["phase"] in {"verified", "rebound"} and args.started_at != new["started_at"],
                "rebind is limited to a new, normal boot")
        now = identity(inspect(new["id"]))
        fresh = current(args, r, started_at=args.started_at, restarts=now["restarts"], finished_at=now["finished_at"])
        status = probe_local(r, bind=True)
        require(status["state"] == "active" and not status["armed"] and status["instance_id"] != r["instance_id"],
                "not a new normal boot")
        health(r)
        current(args, r, started_at=args.started_at, restarts=now["restarts"], finished_at=now["finished_at"])
        journal.log("rebound", new=fresh, instance_id=status["instance_id"], daemon_started_at=status["started_at"],
                    boot_config_sha256=status["loaded_sha256"])
        return
    current(args, r)
    status = probe_local(r)
    if action == "status":
        return status
    if action == "verify":
        require(r["phase"] in {"finished", "verified", "rebound"} and status["state"] == "active"
                and not status["armed"] and new["restart"] == r["restart"],
                "normal policy not restored")
        health(r)
        current(args, r)
        journal.log("verified")
        return
    require(args.instance_id == r["instance_id"], "wrong daemon generation")
    if action == "activate":
        require(r["phase"] == "held" and status["state"] == "held" and status["armed"]
                and new["restart"] == "no", "not held")
    elif action == "finish":
        require(r["phase"] == "active" and status["state"] == "active" and status["armed"]
                and new["restart"] == "no",
                "not awaiting verification")
        health(r)
    else:
        require(action == "drain" and status["state"] == "active", "not running")
    if action == "drain" and new["restart"] != "no":
        new = update_policy(args, journal, "no")
        journal.log("policy_updated", new=new, operation=action)
    proof = local(r, "status", "--issue-for", action)
    # The full scan is over. Cap the remaining interval by the daemon's
    # issue time as well as the local monotonic clock (including Docker I/O).
    remaining = (proof.pop("proof_expires_at_ms") - time.time_ns() // 1_000_000) / 1000
    deadline = time.monotonic() + min(PROOF_SECONDS, remaining)
    token = proof.pop("proof", None)
    require(token and proof == status, "state changed before transition")
    current(args, r)
    if action == "activate":
        database_matches(r)
    require(time.monotonic() < deadline, "expired local authorization")
    journal.log(action + "_intent", operation=action)
    journal.unchanged()
    require(time.monotonic() < deadline, "expired before send")
    journal.attempted = action
    reply = local(r, action, "--instance-id", args.instance_id, "--build-id", r["build_id"],
                  data=json.dumps({"proof": token}).encode())
    require(reply["instance_id"] == args.instance_id, "wrong transition receipt")
    if action == "drain":
        require(reply["state"] == "draining" and reply["armed"], "drain refused")
        journal.log("draining", temporary=file_stamp(Path("qsuited.toml")))
        require(docker("wait", new["id"], timeout=3600).strip() == b"0", "unclean drain")
        stopped = identity(inspect(new["id"]))
        final = current(args, r, state="exited", finished_at=stopped["finished_at"])
        config_matches(r, True)
        offline = snapshot()
        current(args, r, state="exited", finished_at=stopped["finished_at"])
        journal.log("stopped", new=final, stopped_database=offline)
    elif action == "activate":
        require(reply["state"] == "activating" and reply["armed"], "activation refused")
        check_active(args, r, armed=True)
        journal.log("active")
    else:
        require(reply["state"] == "active" and not reply["armed"], "restore refused")
        check_active(args, r, armed=False)
        journal.log("configuration_restored")
        if r["restart"] != "no":
            r["new"] = update_policy(args, journal, r["restart"])
        check_active(args, r, armed=False)
        journal.log("finished")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    subs = parser.add_subparsers(dest="action", required=True)
    subs.add_parser("snapshot", help="Hash the stopped file set before any SQLite read")
    for action in ("create", "start", "status", "activate", "finish", "verify", "rebind", "drain", "inspect"):
        cmd = subs.add_parser(action)
        cmd.add_argument("--record", type=Path, required=True)
        if action == "create":
            for key in ("old-id", "old-image-id", "old-project", "old-started-at", "network",
                        "registry-id", "project", "image", "image-id", "build-id", "config-sha256", "database-sha256"):
                cmd.add_argument("--" + key, required=True)
            cmd.add_argument("--restart", choices=["always", "unless-stopped", "no"], required=True)
        elif action in {"start", "inspect"}:
            cmd.add_argument("--id", required=True)
            cmd.add_argument("--record-sha256", required=True)
        if action not in {"create", "start"}:
            cmd.add_argument("--retirement", type=Path)
            cmd.add_argument("--retirement-sha256")
            if action == "rebind":
                cmd.add_argument("--started-at", required=True)
            if action in {"activate", "finish", "drain"}:
                cmd.add_argument("--instance-id", required=True)
    args = parser.parse_args()
    journal = None
    try:
        if args.action in {"snapshot", "inspect"}:
            emit(snapshot() if args.action == "snapshot" else observe(args))
            return 0
        journal = Journal(args.record, args.action == "create")
        if args.action == "create":
            create(args, journal)
        elif args.action == "start":
            start(args, journal)
        else:
            status = operation(args, journal)
            if status:
                emit(status)
                return 0
        emit(journal.result())
        return 0
    except (Halt, OSError, ValueError, KeyError, IndexError, TypeError, subprocess.SubprocessError) as exc:
        print(str(exc) if isinstance(exc, Halt) else type(exc).__name__, file=sys.stderr)
        attempted = journal is not None and journal.attempted
        emit({"error": attempted + "_unconfirmed" if attempted else "halted",
              "phase": journal.record.get("phase") if journal else None})
        return 3 if attempted else 2


if __name__ == "__main__":
    sys.exit(main())
