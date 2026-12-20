"""Install-time configuration and exact installed source authorization."""

import hashlib
import json
import subprocess
from pathlib import Path

BASE = Path(__file__).resolve().parent.parent
CONFIG = json.loads((BASE / "devbox.json").read_text())
if CONFIG["production_dir"] != "/data/qsuite":
    raise ValueError("unsupported production directory")


def pins():
    values = json.loads((BASE / "script-sha256.json").read_text())
    for name, digest in values.items():
        if Path(name).name != name or len(digest) != 64:
            raise ValueError("invalid script manifest")
        if (
            hashlib.sha256(
                (
                    BASE
                    / ("deploy" if name == "docker-compose.master.yml" else "scripts")
                    / name
                ).read_bytes()
            ).hexdigest()
            != digest
        ):
            raise ValueError("installed script drift")
    return values


def preflight(target):
    """Only the current installed script bytes authorize a candidate transport."""
    required = (
        "deploy-prod.sh",
        "release_manager.py",
        "release_verification.py",
        "release_gate.py",
        "release_recovery.py",
        "release_runtime.py",
        "sre_inspect.py",
        "sre_probe.py",
        "sre_host.py",
        "gh-issue-flow.sh",
    )
    values = pins()
    for name in required:
        expected = values[name]
        data = subprocess.check_output(
            ["/usr/bin/git", "show", f"{target}:scripts/{name}"],
            cwd=Path(CONFIG["release_home"]) / "repo",
        )
        if hashlib.sha256(data).hexdigest() != expected:
            raise ValueError("candidate transport revision needs review")
    compose = (BASE / "deploy/docker-compose.master.yml").read_bytes()
    data = subprocess.check_output(
        ["/usr/bin/git", "show", f"{target}:deploy/docker-compose.master.yml"],
        cwd=Path(CONFIG["release_home"]) / "repo",
    )
    if data != compose:
        raise ValueError("candidate compose revision needs review")
