"""Read-only preflight shared by deploy-prod and both rollback paths (sent over stdin)."""

import hashlib
import json
import os
from pathlib import Path
import stat
import subprocess
import sys


def deployment_pin(directory):
    root = Path(directory)
    config = root / "qsuited.toml"
    if os.path.lexists(root / "qsuited.toml.normal"):
        raise ValueError("maintenance interlock")
    if os.path.lexists(config):
        meta = config.lstat()
        if not stat.S_ISREG(meta.st_mode) or meta.st_nlink != 1:
            raise ValueError("invalid daemon configuration")
        with config.open("rb") as f:
            # Older deployment hosts may not have tomllib. Also reject a damaged
            # marker even when the saved original was lost.
            for line in f:
                key = line.partition(b"#")[0].partition(b"=")[0].strip().strip(b"'\"")
                if key == b"maintenance":
                    raise ValueError("maintenance configuration")

    def docker(*args):
        return subprocess.run(["docker", *args], capture_output=True, check=True, text=True, timeout=15).stdout.strip()

    if docker("ps", "-aq", "--filter", "name=^/qsuited-retained-"):
        raise ValueError("retained daemon")
    named = docker("ps", "-aq", "--no-trunc", "--filter", "name=^/qsuited$")
    services = docker("ps", "-aq", "--no-trunc", "--filter", "label=com.docker.compose.service=qsuited")
    if services != named:
        raise ValueError("ambiguous daemon")
    compose = ["compose", "-f", str(root / "docker-compose.yml")]
    if not named:
        if any(os.path.lexists(root / p) for p in (".last_deployed_sha", "release-history.jsonl")):
            raise ValueError("missing deployed daemon")
        identity = ["empty"]
    else:
        doc = json.loads(docker("container", "inspect", named))[0]
        spec = json.loads(docker(*compose, "config", "--format", "json"))
        service = spec["services"]["qsuited"]
        network = spec["networks"]["default"]["name"]
        labels = doc["Config"]["Labels"]
        mounts = [m for m in doc["Mounts"] if m["Destination"].startswith("/data/qsuite")]
        if (not config.is_file() or doc["Id"] != named or doc["Name"] != "/qsuited"
                or labels["com.docker.compose.project"] != spec["name"]
                or labels["com.docker.compose.service"] != "qsuited"
                or service["container_name"] != "qsuited" or doc["Config"]["Cmd"] != service["command"]
                or doc["HostConfig"]["RestartPolicy"]["Name"] != service["restart"]
                or doc["HostConfig"]["NetworkMode"] != network
                or list(doc["NetworkSettings"]["Networks"]) != [network]
                or docker(*compose, "ps", "-aq", "--no-trunc", "qsuited") != named
                or "QSUITE_LOCAL_CONTROL=1" in doc["Config"]["Env"]
                or len(mounts) != 1 or mounts[0]["Destination"] != "/data/qsuite"
                or mounts[0]["Type"] != "bind" or Path(mounts[0]["Source"]) != root.resolve()):
            raise ValueError("ambiguous Compose target")
        identity = [spec["name"], named, doc["Image"], doc["State"]["StartedAt"],
                    doc["HostConfig"]["NetworkMode"], doc["RestartCount"], meta.st_dev, meta.st_ino,
                    hashlib.sha256(config.read_bytes()).hexdigest()]
    return hashlib.sha256(json.dumps(identity).encode()).hexdigest()


def require_deploy_target(directory, expected):
    try:
        pin = deployment_pin(directory)
        if expected and expected != pin:
            raise ValueError("deployment generation changed")
        return pin
    except Exception:
        sys.exit("PRE_STOP_HALTED: maintenance or unexpected Compose target")
