"""Dedicated SRE forced command, exact request bytes and a server-owned read token."""

import hashlib
import json
import os
import shlex
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent


def main():
    config = json.loads((HERE / "gateway.json").read_text())
    expected = "python3 -I -B -c " + shlex.quote(
        "import sys; exec(sys.stdin.read(int(sys.stdin.readline())))"
    )
    if os.environ.get("SSH_ORIGINAL_COMMAND") != expected:
        raise ValueError("command denied")
    wire = sys.stdin.buffer.read(60000)
    if hashlib.sha256(wire).hexdigest() != config["collector_sha256"]:
        raise ValueError("request denied")
    return subprocess.run(
        ["/usr/bin/python3", "-I", "-B", str(HERE / "collector.py")],
        input=Path(config["token_file"]).read_bytes(),
        timeout=40,
        check=False,
        env={"PATH": "/usr/bin:/bin", "LANG": "C.UTF-8"},
    ).returncode


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (KeyError, TypeError, ValueError, OSError, subprocess.SubprocessError):
        sys.exit("SRE probe unavailable or denied")
