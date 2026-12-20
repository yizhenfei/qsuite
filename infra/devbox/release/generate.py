"""Generate an offline forced-command bundle from the current pinned repository scripts."""

import argparse
import ast
import hashlib
import json
import re
import shutil
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from config import BASE, CONFIG, pins

HERE = Path(__file__).resolve().parent


def literal(name, symbol):
    nodes = ast.parse((BASE / "scripts" / name).read_text()).body
    matches = [
        n.value
        for n in nodes
        if isinstance(n, ast.Assign)
        and any(isinstance(t, ast.Name) and t.id == symbol for t in n.targets)
    ]
    if len(matches) != 1:
        raise ValueError("unsupported pinned protocol shape")
    value = ast.literal_eval(matches[0])
    if not isinstance(value, str):
        raise TypeError("unsupported protocol literal")
    return value


def generate(output):
    pins()
    output.mkdir(parents=True, exist_ok=False)
    shutil.copyfile(HERE / "gateway.py", output / "gate.py")
    (output / "control.py").write_text(literal("release_runtime.py", "REMOTE"))
    (output / "backup_verify.py").write_text(literal("release_runtime.py", "BACKUP_VERIFY"))
    probe = (BASE / "scripts/sre_probe.py").read_text()
    collector = (
        probe
        + "\n"
        + (BASE / "scripts/sre_host.py").read_text()
        + "\n"
        + literal("sre_inspect.py", "REMOTE")
    )
    # Extract only snapshot's explicitly named protocol assignment, never execute source.
    module = ast.parse((BASE / "scripts/release_recovery.py").read_text())
    function = next(
        n
        for n in module.body
        if isinstance(n, ast.FunctionDef) and n.name == "snapshot"
    )
    assignments = [
        n.value
        for n in function.body
        if isinstance(n, ast.Assign)
        and any(isinstance(t, ast.Name) and t.id == "program" for t in n.targets)
    ]
    expression = assignments[0]
    if not (
        isinstance(expression, ast.BinOp)
        and isinstance(expression.left, ast.Name)
        and expression.left.id == "source"
        and isinstance(expression.op, ast.Add)
        and isinstance(expression.right, ast.Constant)
        and isinstance(expression.right.value, str)
    ):
        raise ValueError("unsupported tracked protocol")
    tracked = (
        'import sys\ndeadline = __import__("time").monotonic() + 5\n'
        + probe
        + expression.right.value
    )
    (output / "tracked.py").write_text(tracked)
    (output / "collector.py").write_text(collector)
    wire = (str(len(collector)) + "\n" + collector).encode()
    config = {
        "compose_sha256": hashlib.sha256(
            (BASE / "deploy/docker-compose.master.yml").read_bytes()
        ).hexdigest(),
        "collector_sha256": hashlib.sha256(wire).hexdigest(),
        "production_home": CONFIG["production_home"],
        "token_file": str(
            Path(CONFIG["production_home"]) / ".config/qsuite/readonly-devbox.token"
        ),
    }
    shutil.copyfile(HERE / "reader.py", output / "reader.py")
    (output / "gateway.json").write_text(json.dumps(config, indent=2) + "\n")
    scripts = re.findall(
        r"<<'(REMOTE_\w+)'\n(.*?)\n\1\n",
        (BASE / "scripts/deploy-prod.sh").read_text(),
        re.DOTALL,
    )
    if {name for name, _ in scripts} != {
        "REMOTE_FULL",
        "REMOTE_PACK",
        "REMOTE_PUSH",
        "REMOTE_REGISTRY_PREP",
        "REMOTE_RESTART",
        "REMOTE_CHECK_WORKER_BASE",
    } or len(scripts) != 6:
        raise ValueError("unsupported deployment protocol")
    payloads = dict(scripts)
    registry_push = payloads.pop("REMOTE_PUSH")
    for name, body in payloads.items():
        if name in ("REMOTE_FULL", "REMOTE_PACK", "REMOTE_RESTART"):
            body = registry_push + "\n" + body
        (output / (name + ".sh")).write_text(body + "\n")
    for template in ("qsuite-release@.service", "qsuite-release.socket"):
        text = (HERE.parent / "systemd" / template).read_text()
        for key, value in CONFIG.items():
            if isinstance(value, (str, int)):
                text = text.replace("@" + key.upper() + "@", str(value))
        (output / template).write_text(text)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    generate(parser.parse_args().output)
