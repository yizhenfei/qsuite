#!/usr/bin/env python3
"""Classify and enforce high-risk PR gates defined in docs/design/release-model.md."""

from __future__ import annotations

import argparse
import fnmatch
import json
import re
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent

DESTRUCTIVE_DDL_RE = re.compile(
    r"\b(?:DROP\s+TABLE|DROP\s+COLUMN|DROP\s+DATABASE)\b",
    re.IGNORECASE,
)


def _is_test_path(path: str) -> bool:
    p = Path(path)
    return (
        "tests" in p.parts
        or p.stem == "tests"
        or p.stem.endswith("_tests")
        or p.name.startswith("test_")
    )


def _is_schema_migration_file(path: str) -> bool:
    if path.startswith("crates/qsuite-factor-store/src/") or path.startswith(
        "crates/qsuite-backtest-store/src/"
    ):
        name = Path(path).name
        return (
            name in {"lib.rs", "store.rs"}
            or fnmatch.fnmatch(name, "*schema*.sql")
            or fnmatch.fnmatch(name, "*migrate*.rs")
            or fnmatch.fnmatch(name, "*upgrade*.rs")
        )
    if path.startswith("crates/qsuite-jobs/src/"):
        rel = path.removeprefix("crates/qsuite-jobs/src/")
        name = Path(path).name
        return (
            rel == "store.rs"
            or (rel.startswith("store/") and rel.endswith(".rs"))
            or fnmatch.fnmatch(name, "*schema*.sql")
            or fnmatch.fnmatch(name, "*migrate*.rs")
        )
    if path.startswith("crates/qsuite-storage/src/"):
        name = Path(path).name
        return name == "sqlite.rs" or fnmatch.fnmatch(name, "*schema*.sql")
    return False


def _is_container_runtime_file(path: str) -> bool:
    return path in {"Dockerfile", ".dockerignore"} or path.startswith("deploy/")


def _is_protocol_contract_file(path: str) -> bool:
    return (
        path == "crates/qsuite-worker-proto/src/lib.rs"
        or path == "web/src/api/types.ts"
        or path.startswith("bins/qsuited/src/http/")
        or path.startswith("bins/qsuite/")
    )


def _is_quant_semantics_file(path: str) -> bool:
    return bool(
        re.match(r"^crates/qsuite-(factor|eval|backtest|combine)/", path)
    )


def scan_destructive_ddl(diff_text: str) -> list[dict[str, str]]:
    """Detect added destructive SQL DDL statements outside test files."""
    findings: list[dict[str, str]] = []
    current_file = ""
    for line in diff_text.splitlines():
        if line.startswith("+++ b/"):
            current_file = line.removeprefix("+++ b/").strip()
            continue
        if not current_file or _is_test_path(current_file):
            continue
        if not current_file.endswith((".rs", ".sql")):
            continue
        if line.startswith("+") and not line.startswith("+++"):
            content = line[1:]
            match = DESTRUCTIVE_DDL_RE.search(content)
            if match:
                findings.append(
                    {
                        "file": current_file,
                        "statement": match.group(0).upper(),
                        "line": content.strip(),
                    }
                )
    return findings


def classify_changes(files: list[str], diff_text: str = "") -> dict[str, Any]:
    cleaned = sorted({f.strip() for f in files if f.strip()})
    by_domain: dict[str, list[str]] = {
        "schema-migration": [f for f in cleaned if _is_schema_migration_file(f)],
        "container-runtime": [f for f in cleaned if _is_container_runtime_file(f)],
        "protocol-contract": [f for f in cleaned if _is_protocol_contract_file(f)],
        "quant-semantics": [f for f in cleaned if _is_quant_semantics_file(f)],
    }
    domains = [name for name, matched in by_domain.items() if matched]
    destructive = scan_destructive_ddl(diff_text) if diff_text else []
    return {
        "domains": domains,
        "files_by_domain": {k: v for k, v in by_domain.items() if v},
        "destructive_ddl": destructive,
    }


def render_summary(result: dict[str, Any], enforce_results: list[tuple[str, bool]] | None = None) -> str:
    domains: list[str] = result["domains"]
    lines = ["## Risk Gates Summary", ""]
    if not domains:
        lines.append("No elevated risk domains detected.")
        return "\n".join(lines) + "\n"

    lines.append(f"Detected risk domains: {', '.join(f'`{d}`' for d in domains)}")
    lines.append("")

    for domain in domains:
        files = result["files_by_domain"].get(domain, [])
        lines.append(f"### `{domain}` ({len(files)} file(s))")
        for f in files[:10]:
            lines.append(f"- `{f}`")
        if len(files) > 10:
            lines.append(f"- ... and {len(files) - 10} more")
        if domain == "protocol-contract":
            lines.append("- Note: verify `qworker` `426` reconnect and remote `qsuite` CLI upgrade impact.")
        if domain == "quant-semantics":
            lines.append("- Note: confirm whether this change is a `bit-exact` refactor or an intentional metric/sample change.")
        lines.append("")

    destructive = result.get("destructive_ddl") or []
    if destructive:
        lines.append("### Destructive DDL Warning")
        for item in destructive:
            lines.append(f"- `{item['file']}`: `{item['statement']}` (`{item['line']}`)")
        lines.append("")

    if enforce_results is not None:
        lines.append("### Enforced Checks")
        for label, ok in enforce_results:
            mark = "PASS" if ok else "FAIL"
            lines.append(f"- [{mark}] {label}")
        lines.append("")

    return "\n".join(lines) + "\n"


def _run_cmd(cmd: list[str]) -> bool:
    print(f"==> [risk-gates] {' '.join(cmd)}", flush=True)
    proc = subprocess.run(cmd, cwd=ROOT, check=False)
    return proc.returncode == 0


def enforce_domains(result: dict[str, Any], *, skip_docker: bool = False) -> tuple[bool, list[tuple[str, bool]]]:
    domains = set(result["domains"])
    checks: list[tuple[str, bool]] = []
    invariants_ran = False

    if "schema-migration" in domains:
        if shutil.which("cargo-nextest"):
            cmd = [
                "cargo",
                "nextest",
                "run",
                "--locked",
                "-p",
                "qsuited",
                "--test",
                "schema_migration_regression",
            ]
        else:
            cmd = [
                "cargo",
                "test",
                "--locked",
                "-p",
                "qsuited",
                "--test",
                "schema_migration_regression",
            ]
        checks.append(("SQLite cross-version migration regression", _run_cmd(cmd)))

    if "container-runtime" in domains:
        ok_inv = _run_cmd([sys.executable, "scripts/check-invariants.py"])
        invariants_ran = True
        checks.append(("Dockerfile & architectural invariants", ok_inv))
        if skip_docker:
            print("==> [risk-gates] --skip-docker set; skipping Docker runtime-base build.", flush=True)
        elif shutil.which("docker"):
            ok_build = _run_cmd(
                [
                    "docker",
                    "build",
                    "--target",
                    "runtime-base",
                    "-t",
                    "qsuite-ci-runtime-base:check",
                    ".",
                ]
            )
            checks.append(("Docker runtime-base build", ok_build))
            if ok_build:
                probe = (
                    "for bin in rustc cargo node python3; do "
                    "if command -v \"$bin\" >/dev/null 2>&1; then "
                    "echo \"FORBIDDEN binary found: $bin\" >&2; exit 1; fi; done; "
                    "if [ -e /app/web/dist ]; then "
                    "echo \"FORBIDDEN /app/web/dist found\" >&2; exit 1; fi; "
                    "echo 'runtime-base isolation OK'"
                )
                ok_iso = _run_cmd(
                    [
                        "docker",
                        "run",
                        "--rm",
                        "--entrypoint",
                        "/bin/sh",
                        "qsuite-ci-runtime-base:check",
                        "-c",
                        probe,
                    ]
                )
                checks.append(("Docker runtime-base isolation probe", ok_iso))
        else:
            print("==> [risk-gates] docker not available; skipping container build probe.", flush=True)

    if "protocol-contract" in domains and not invariants_ran:
        ok_inv = _run_cmd([sys.executable, "scripts/check-invariants.py"])
        checks.append(("Protocol & web API contract invariants", ok_inv))

    if "quant-semantics" in domains:
        ok_rec = _run_cmd(["bash", "scripts/qa-check.sh", "reconcile"])
        checks.append(("Reconcile baseline tests (jq + crypto)", ok_rec))

    all_ok = all(ok for _, ok in checks)
    return all_ok, checks


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("classify", "enforce"), default="classify")
    parser.add_argument("--files-file", type=Path, default=None)
    parser.add_argument("--diff-file", type=Path, default=None)
    parser.add_argument("--summary-file", type=Path, default=None)
    parser.add_argument("--skip-docker", action="store_true")
    args = parser.parse_args()

    if args.files_file is not None:
        files = args.files_file.read_text(encoding="utf-8").splitlines()
    else:
        files = sys.stdin.read().splitlines()

    diff_text = args.diff_file.read_text(encoding="utf-8") if args.diff_file and args.diff_file.is_file() else ""
    result = classify_changes(files, diff_text)

    if args.mode == "classify":
        print(json.dumps(result, ensure_ascii=False))
        if args.summary_file is not None:
            args.summary_file.write_text(render_summary(result), encoding="utf-8")
        return 0

    all_ok, check_results = enforce_domains(result, skip_docker=args.skip_docker)
    summary = render_summary(result, enforce_results=check_results)
    if args.summary_file is not None:
        args.summary_file.write_text(summary, encoding="utf-8")
    else:
        print(summary)
    return 0 if all_ok else 1


if __name__ == "__main__":
    sys.exit(main())
