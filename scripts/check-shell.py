"""Offline Bash syntax and ShellCheck checks for QSuite's operational scripts."""

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

# Only extract QSuite's literal deployment blocks, never expand or execute shell text.
HEREDOC = re.compile(
    r"<<'(?P<tag>REMOTE_\w+|EOF)'[^\n]*\n(?P<body>.*?)^(?P=tag)$",
    re.MULTILINE | re.DOTALL,
)
REGISTRY = re.compile(
    r"docker exec qsuite-registry sh -c '\n(?P<body>.*?)^'\)", re.MULTILINE | re.DOTALL
)


def fragments(path, text):
    yield 0, None, text
    if path.name not in {"deploy-prod.sh", "install-host-clis.sh"}:
        return
    for match in HEREDOC.finditer(text):
        if match["tag"] != "EOF" or match["body"].startswith("#!"):
            yield text.count("\n", 0, match.start("body")), "bash", match["body"]
    for match in REGISTRY.finditer(text):
        yield text.count("\n", 0, match.start("body")), "sh", match["body"]


def check(path, offset, dialect, text, review):
    where = f"{path}:{offset + 1}"
    parsed = subprocess.run(
        [dialect or "bash", "-n"], input=text, check=False, text=True
    )
    if parsed.returncode:
        print(f"{where}: shell syntax check failed", file=sys.stderr)
        return False
    args = ["shellcheck", "--norc", "--format=json"]
    if dialect:
        args.extend(["-s", dialect])
    if review:
        args.extend(["-o", "check-extra-masked-returns,check-set-e-suppressed"])
    result = subprocess.run(
        args + ["-"], input=text, check=False, text=True, stdout=subprocess.PIPE
    )
    if result.returncode not in (0, 1):
        sys.exit(f"{where}: ShellCheck failed with status {result.returncode}")
    diagnostics = json.loads(result.stdout)
    if not isinstance(diagnostics, list) or (result.returncode and not diagnostics):
        sys.exit(f"{where}: incomplete ShellCheck result")
    passed = True
    for item in diagnostics:
        level = item["level"]
        if level not in ("info", "style"):
            passed = False
        print(
            f"{path}:{offset + item['line']}:{item['column']}: {level}: "
            f"{item['message']} [SC{item['code']}]"
        )
    return passed


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--review",
        action="store_true",
        help="include optional failure-handling diagnostics",
    )
    args = parser.parse_args()
    if not shutil.which("shellcheck"):
        sys.exit(
            "ShellCheck is required. Install with brew install shellcheck or apt-get install shellcheck."
        )
    # Keep local settings from changing the CI severity policy.
    os.environ.pop("SHELLCHECK_OPTS", None)
    paths = sorted(
        p for d in ("scripts", "deploy") for p in Path(d).rglob("*.sh") if p.is_file()
    )
    hooks_dir = Path(".githooks")
    if hooks_dir.is_dir():
        paths.extend(
            sorted(
                p
                for p in hooks_dir.iterdir()
                if p.is_file() and not p.name.startswith(".") and p.suffix != ".md"
            )
        )
    if not paths:
        sys.exit("No shell scripts found")
    passed = True
    count = 0
    for path in paths:
        for offset, dialect, text in fragments(path, path.read_text(encoding="utf-8")):
            count += 1
            if not check(path, offset, dialect, text, args.review):
                passed = False
    print(
        f"Checked {len(paths)} scripts and {count - len(paths)} embedded scripts. "
        "Syntax errors, ShellCheck errors and warnings block QA."
    )
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
