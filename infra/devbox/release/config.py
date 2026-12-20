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
    """Verify installed scripts match pins and candidate compose matches the gateway."""
    pins()
    compose = (BASE / "deploy/docker-compose.master.yml").read_bytes()
    data = subprocess.check_output(
        ["/usr/bin/git", "show", f"{target}:deploy/docker-compose.master.yml"],
        cwd=Path(CONFIG["release_home"]) / "repo",
    )
    if data != compose:
        raise ValueError("candidate compose revision needs review")
