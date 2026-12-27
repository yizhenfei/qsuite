#!/usr/bin/env python3
"""Pure-stdlib helper commands for scripts/deploy-prod.sh release gates."""

from __future__ import annotations

import argparse
import base64
import fnmatch
import json
import re
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def _is_full_image_path(path: str) -> bool:
    return path in {"Dockerfile", ".dockerignore"} or path.startswith("deploy/")


def _is_migration_path(path: str) -> bool:
    if path.startswith("crates/qsuite-factor-service/src/") or path.startswith(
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


def _is_protocol_or_cli_path(path: str) -> bool:
    return (
        path == "crates/qsuite-worker-proto/src/lib.rs"
        or path == "web/src/api/types.ts"
        or path.startswith("bins/qsuite/")
        or path.startswith("bins/qsuited/src/http/")
    )


def classify_diff(paths: list[str]) -> dict[str, Any]:
    cleaned = [p.strip() for p in paths if p.strip()]
    full_image_files = [p for p in cleaned if _is_full_image_path(p)]
    migration_files = [p for p in cleaned if _is_migration_path(p)]
    protocol_files = [p for p in cleaned if _is_protocol_or_cli_path(p)]
    return {
        "full_image": bool(full_image_files),
        "has_migration": bool(migration_files),
        "notify_protocol_cli": bool(protocol_files),
        "full_image_files": full_image_files,
        "migration_files": migration_files,
        "protocol_files": protocol_files,
    }


def verify_ci(runs: Any, commit: str) -> tuple[bool, str]:
    if not isinstance(runs, list) or not runs:
        return False, f"no CI workflow runs found for commit {commit}"
    matching = [
        r
        for r in runs
        if isinstance(r, dict)
        and (not r.get("headSha") or r.get("headSha") == commit)
    ]
    push_runs = [r for r in matching if r.get("event") == "push"]
    if not push_runs:
        return (
            False,
            f"no push-event CI run found for commit {commit} (found events: "
            f"{sorted({str(r.get('event')) for r in matching})})",
        )
    for run in push_runs:
        if run.get("status") == "completed" and run.get("conclusion") == "success":
            run_id = run.get("databaseId", "unknown")
            return True, f"verified push CI run {run_id} succeeded for {commit}"
    summary = ", ".join(
        f"id={r.get('databaseId', '?')} status={r.get('status')} conclusion={r.get('conclusion')}"
        for r in push_runs
    )
    return False, f"push CI has not succeeded for commit {commit}: {summary}"


def resolve_health_timeout(has_migration: int, override: str | None) -> int:
    if override is not None and override != "":
        if not re.fullmatch(r"[1-9][0-9]*", override):
            raise ValueError(f"--health-timeout must be a positive integer, got: {override!r}")
        return int(override)
    return 1800 if has_migration == 1 else 120


def check_health_payload(raw: str, expected_build_id: str) -> tuple[int, str]:
    try:
        doc = json.loads(raw)
    except json.JSONDecodeError as exc:
        return 1, f"invalid /api/health JSON: {exc}"
    if not isinstance(doc, dict):
        return 1, "/api/health payload is not a JSON object"
    if doc.get("status") != "ok":
        return 1, f"/api/health status is not ok: {doc.get('status')!r}"
    actual = doc.get("build_id")
    if actual != expected_build_id:
        return 2, f"/api/health build_id mismatch: expected={expected_build_id!r}, actual={actual!r}"
    return 0, f"healthy build_id={actual} protocol_version={doc.get('protocol_version')}"


def parse_ledger(raw: str) -> list[dict[str, Any]]:
    entries: list[dict[str, Any]] = []
    for line in raw.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            doc = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(doc, dict):
            entries.append(doc)
    return entries


def latest_succeeded(entries: list[dict[str, Any]]) -> dict[str, Any] | None:
    for entry in reversed(entries):
        if entry.get("result") == "succeeded":
            return entry
    return None


def select_rollback(
    raw_ledger: str,
    after_db_restore: int,
    *,
    locked_target_sha: str = "",
    locked_build_id: str = "",
    locked_from_sha: str = "",
) -> tuple[int, dict[str, Any] | None, str]:
    entries = parse_ledger(raw_ledger)
    current = latest_succeeded(entries)
    if current is None:
        return 1, None, "release-history.jsonl 中没有可用的成功发布记录，无法回滚"

    locked_target = locked_target_sha.strip().lower()
    locked_bid = locked_build_id.strip()
    locked_from = locked_from_sha.strip().lower()
    locked_mode = bool(locked_target or locked_bid or locked_from)

    if locked_mode:
        if not locked_target or not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", locked_target):
            return 4, None, f"锁定回滚模式要求完整 40/64 位 --rollback-target SHA，收到: {locked_target_sha!r}"
        expected_bid = f"{locked_target[:12]}-linux-x86_64"
        if locked_bid and locked_bid != expected_bid:
            return 4, None, f"锁定 --rollback-build-id ({locked_bid!r}) 与 --rollback-target ({expected_bid!r}) 不一致"
        if locked_from and not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", locked_from):
            return 4, None, f"锁定 --rollback-from 必须为完整 40/64 位 SHA，收到: {locked_from_sha!r}"
        actual_curr = str(current.get("target_sha") or "").strip().lower()
        actual_prev = str(current.get("prev_sha") or "").strip().lower()
        if locked_from and actual_curr != locked_from:
            return (
                4,
                None,
                f"拒绝重新选版：台账最新成功版本已变为 {actual_curr[:12] or 'none'}，"
                f"与锁定的待回滚版本 {locked_from[:12]} 不一致",
            )
        if actual_prev != locked_target:
            return (
                4,
                None,
                f"拒绝重新选版：台账当前上一版本为 {actual_prev[:12] or 'none'}，"
                f"与锁定的回滚目标 {locked_target[:12]} 不一致",
            )

    prev_sha = current.get("prev_sha")
    if not prev_sha or not isinstance(prev_sha, str):
        return 1, None, "无上一可回退版本（当前成功记录缺少 prev_sha）"
    prev_sha_norm = prev_sha.strip()
    if not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", prev_sha_norm):
        return 4, None, f"台账记录 prev_sha 非法（须为完整 40/64 位小写 hex）: {prev_sha!r}"

    curr_sha_raw = current.get("target_sha")
    if not isinstance(curr_sha_raw, str) or not re.fullmatch(
        r"[0-9a-f]{40}|[0-9a-f]{64}", curr_sha_raw.strip()
    ):
        return 4, None, f"台账记录 target_sha 非法（须为完整 40/64 位小写 hex）: {curr_sha_raw!r}"
    curr_sha_norm = curr_sha_raw.strip()

    if "short_sha" in current:
        raw_short = current.get("short_sha")
        if (
            not isinstance(raw_short, str)
            or not re.fullmatch(r"[0-9a-f]{7,64}", raw_short.strip())
            or len(raw_short.strip()) > len(curr_sha_norm)
            or not curr_sha_norm.startswith(raw_short.strip())
        ):
            return (
                4,
                None,
                f"台账记录 short_sha ({raw_short!r}) 与 target_sha ({curr_sha_norm!r}) 不匹配",
            )

    if "build_id" in current:
        raw_bid = current.get("build_id")
        expected_curr_bid = f"{curr_sha_norm[:12]}-linux-x86_64"
        if not isinstance(raw_bid, str) or raw_bid.strip() != expected_curr_bid:
            return (
                4,
                None,
                f"台账记录 build_id ({raw_bid!r}) 缺失或与 target_sha ({expected_curr_bid!r}) 不一致",
            )

    if "has_migration" not in current or type(current["has_migration"]) is not bool:
        return (
            4,
            None,
            f"台账记录缺少或存在非布尔 has_migration 字段（收到 {current.get('has_migration')!r}），拒绝执行回滚",
        )
    has_migration = current["has_migration"]

    backup = current.get("pre_migration_backup")
    if backup is not None and not isinstance(backup, str):
        return (
            4,
            None,
            f"台账记录 pre_migration_backup 必须为字符串或 null，收到 {type(backup).__name__}",
        )
    if not has_migration and isinstance(backup, str) and backup.strip():
        return (
            4,
            None,
            f"台账记录矛盾：has_migration=false 但保留了 pre_migration_backup ({backup!r})，拒绝跳过恢库直接切镜像",
        )
    if has_migration and after_db_restore != 1:
        backup_hint = backup if backup else "<pre-migration backup path missing>"
        msg = "\n".join(
            [
                f"拒绝执行裸镜像回滚：当前版本 {current.get('short_sha')} 含 SQLite Schema 迁移（has_migration=true）。",
                "旧版二进制打开新版 Schema 会被 schema_migrations 校验拒启。请选择以下合规恢复路径：",
                "  1. 首选（Roll-Forward）：创建 hotfix 分支提 PR 合入 main，通过 CI 后执行 scripts/deploy-prod.sh 向前修复。",
                f"  2. 极端停服回档：停止 qsuited 容器 -> 使用备份 {backup_hint} 恢复 qsuite.db 并清理旧 -wal/-shm -> 执行 scripts/deploy-prod.sh --rollback --after-db-restore。",
            ]
        )
        return 3, None, msg
    resolved_prev_sha = locked_target if locked_mode else prev_sha_norm
    prev_short = resolved_prev_sha[:12]
    prev_build_id = locked_bid or f"{prev_short}-linux-x86_64"
    return (
        0,
        {
            "current_sha": curr_sha_norm,
            "current_short": current.get("short_sha") or curr_sha_norm[:12],
            "prev_sha": resolved_prev_sha,
            "prev_short": prev_short,
            "prev_build_id": prev_build_id,
            "has_migration": has_migration,
            "pre_migration_backup": backup,
        },
        "",
    )


def extract_protocol_version(path: Path) -> int:
    text = path.read_text(encoding="utf-8")
    match = re.search(r"pub\s+const\s+PROTOCOL_VERSION\s*:\s*u32\s*=\s*(\d+)\s*;", text)
    if not match:
        raise ValueError(f"PROTOCOL_VERSION not found in {path}")
    return int(match.group(1))


def format_ledger_entry(args: argparse.Namespace) -> dict[str, Any]:
    deployed_at = args.deployed_at or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    return {
        "deployed_at": deployed_at,
        "action": args.action,
        "target_sha": args.target_sha,
        "short_sha": args.short_sha,
        "build_id": args.build_id,
        "prev_sha": args.prev_sha or None,
        "full_image": bool(args.full_image),
        "has_migration": bool(args.has_migration),
        "pre_migration_backup": args.pre_migration_backup or None,
        "ci_verified": bool(args.ci_verified),
        "protocol_version": int(args.protocol_version),
        "result": args.result,
    }


def format_status(
    raw_ledger: str,
    last_deployed_sha: str,
    health_raw: str,
    behind_count: str,
) -> str:
    entries = parse_ledger(raw_ledger)
    current = latest_succeeded(entries)
    lines: list[str] = ["=== QSuite Production Status ==="]
    try:
        health = json.loads(health_raw) if health_raw.strip() else None
    except json.JSONDecodeError:
        health = None

    if isinstance(health, dict):
        lines.append(
            f"Live /api/health : status={health.get('status')} "
            f"build_id={health.get('build_id', 'unknown')} "
            f"protocol_version={health.get('protocol_version', 'unknown')}"
        )
    else:
        lines.append("Live /api/health : unreachable or invalid JSON")

    if current is not None:
        live_short = current.get("short_sha") or str(current.get("target_sha", ""))[:12]
        lines.append(
            f"Ledger baseline  : {live_short} ({current.get('action')}, "
            f"deployed_at={current.get('deployed_at')}, "
            f"has_migration={current.get('has_migration')})"
        )
        can_fast_rb = bool(current.get("prev_sha")) and not bool(current.get("has_migration"))
        if can_fast_rb:
            lines.append(f"Fast rollback    : YES (to {str(current['prev_sha'])[:12]})")
        elif current.get("has_migration"):
            lines.append(
                "Fast rollback    : NO (has_migration=true; roll-forward or restore backup first)"
            )
        else:
            lines.append("Fast rollback    : NO (no prev_sha recorded)")
    elif last_deployed_sha.strip():
        lines.append(f"Legacy baseline  : {last_deployed_sha.strip()} (.last_deployed_sha)")
        lines.append("Fast rollback    : NO (no release-history.jsonl yet)")
    else:
        lines.append("Ledger baseline  : none")
        lines.append("Fast rollback    : NO")

    if behind_count.strip():
        lines.append(f"Behind origin/main: {behind_count.strip()} PR(s) (--first-parent)")
    else:
        lines.append("Behind origin/main: unknown")

    if entries:
        lines.append("")
        lines.append("Recent releases (up to 5):")
        for entry in entries[-5:]:
            lines.append(
                f"  - {entry.get('deployed_at')} | {entry.get('action')} | "
                f"{entry.get('short_sha')} | result={entry.get('result')} | "
                f"migration={entry.get('has_migration')} | ci={entry.get('ci_verified')}"
            )
    return "\n".join(lines)


DEFAULT_PRE_RELEASE_BACKUP_KEEP = 2


def resolve_backup_keep(raw: str | None) -> int:
    if raw is None or raw == "":
        return DEFAULT_PRE_RELEASE_BACKUP_KEEP
    if not re.fullmatch(r"[1-9][0-9]*", raw):
        raise ValueError(
            f"DEPLOY_PRE_RELEASE_BACKUP_KEEP must be a positive integer, got: {raw!r}"
        )
    return int(raw)


def _is_pre_release_backup_name(name: str) -> bool:
    return (
        name.startswith("pre-release-")
        and name.endswith(".db")
        and len(name) > len("pre-release-.db")
    )


def _format_bytes(num_bytes: int) -> str:
    if num_bytes >= 1024**3:
        return f"{num_bytes / 1024**3:.2f} GiB"
    if num_bytes >= 1024**2:
        return f"{num_bytes / 1024**2:.1f} MiB"
    if num_bytes >= 1024:
        return f"{num_bytes / 1024:.1f} KiB"
    return f"{num_bytes} B"


def prune_pre_release_backups(
    backups_dir: Path,
    keep: int = DEFAULT_PRE_RELEASE_BACKUP_KEEP,
    protect: list[str] | None = None,
    dry_run: bool = False,
) -> dict[str, Any]:
    if isinstance(keep, bool) or not isinstance(keep, int) or keep < 1:
        raise ValueError(f"keep must be a positive integer, got: {keep!r}")
    if not backups_dir.is_dir():
        return {
            "backups_dir": str(backups_dir),
            "keep": keep,
            "kept": [],
            "deleted": [],
            "freed_bytes": 0,
            "freed_human": "0 B",
            "errors": [],
        }

    backups_root = backups_dir.resolve()
    protected_names: set[str] = set()
    for raw_item in protect or []:
        item = raw_item.strip()
        if not item:
            continue
        p = Path(item)
        if len(p.parts) == 1 or p.parent.resolve() == backups_root:
            protected_names.add(p.name)

    candidates: list[tuple[int, str, Path, int]] = []
    for entry in backups_dir.iterdir():
        if not _is_pre_release_backup_name(entry.name):
            continue
        if entry.is_symlink() or not entry.is_file():
            continue
        try:
            st = entry.stat()
        except FileNotFoundError:
            continue
        candidates.append((st.st_mtime_ns, entry.name, entry, st.st_size))

    candidates.sort(key=lambda item: (item[0], item[1]), reverse=True)

    kept_set = {name for _, name, _, _ in candidates if name in protected_names}
    for _, name, _, _ in candidates:
        if len(kept_set) >= keep:
            break
        kept_set.add(name)

    kept = [name for _, name, _, _ in candidates if name in kept_set]
    to_delete = [item for item in candidates if item[1] not in kept_set]

    deleted: list[str] = []
    freed_bytes = 0
    errors: list[dict[str, str]] = []
    for _, name, path, size in to_delete:
        if dry_run:
            deleted.append(name)
            freed_bytes += size
            continue
        try:
            path.unlink()
        except FileNotFoundError:
            continue
        except OSError as exc:
            errors.append({"name": name, "error": str(exc)})
            continue
        deleted.append(name)
        freed_bytes += size

    return {
        "backups_dir": str(backups_dir),
        "keep": keep,
        "kept": kept,
        "deleted": deleted,
        "freed_bytes": freed_bytes,
        "freed_human": _format_bytes(freed_bytes),
        "errors": errors,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="cmd", required=True)

    sub.add_parser("classify-diff")

    p_ci = sub.add_parser("verify-ci")
    p_ci.add_argument("--commit", required=True)

    p_timeout = sub.add_parser("resolve-health-timeout")
    p_timeout.add_argument("--has-migration", type=int, choices=(0, 1), required=True)
    p_timeout.add_argument("--override", default=None)

    p_health = sub.add_parser("check-health-payload")
    p_health.add_argument("--expected-build-id", required=True)

    p_rb = sub.add_parser("select-rollback")
    p_rb.add_argument("--after-db-restore", type=int, choices=(0, 1), default=0)
    p_rb.add_argument("--locked-target-sha", default="")
    p_rb.add_argument("--locked-build-id", default="")
    p_rb.add_argument("--locked-from-sha", default="")

    p_proto = sub.add_parser("extract-protocol-version")
    p_proto.add_argument("path", type=Path)

    p_ledger = sub.add_parser("format-ledger-entry")
    p_ledger.add_argument("--deployed-at", default="")
    p_ledger.add_argument("--action", required=True, choices=("deploy", "rollback"))
    p_ledger.add_argument("--target-sha", required=True)
    p_ledger.add_argument("--short-sha", required=True)
    p_ledger.add_argument("--build-id", required=True)
    p_ledger.add_argument("--prev-sha", default="")
    p_ledger.add_argument("--full-image", type=int, choices=(0, 1), required=True)
    p_ledger.add_argument("--has-migration", type=int, choices=(0, 1), required=True)
    p_ledger.add_argument("--pre-migration-backup", default="")
    p_ledger.add_argument("--ci-verified", type=int, choices=(0, 1), required=True)
    p_ledger.add_argument("--protocol-version", type=int, required=True)
    p_ledger.add_argument("--result", required=True, choices=("succeeded", "failed"))

    p_status = sub.add_parser("format-status")
    p_status.add_argument("--ledger-file", type=Path, required=True)
    p_status.add_argument("--last-sha", default="")
    p_status.add_argument("--health", default="")
    p_status.add_argument("--behind-count", default="")

    p_keep = sub.add_parser("resolve-backup-keep")
    p_keep.add_argument("--value", default="")

    p_prune = sub.add_parser("prune-pre-release-backups")
    p_prune.add_argument("--config-b64", default="")
    p_prune.add_argument("--backups-dir", type=Path, default=None)
    p_prune.add_argument("--keep", default=str(DEFAULT_PRE_RELEASE_BACKUP_KEEP))
    p_prune.add_argument("--protect", action="append", default=[])
    p_prune.add_argument("--dry-run", action="store_true")

    args = parser.parse_args()

    if args.cmd == "classify-diff":
        result = classify_diff(sys.stdin.read().splitlines())
        print(json.dumps(result, ensure_ascii=False))
        return 0

    if args.cmd == "verify-ci":
        try:
            runs = json.loads(sys.stdin.read())
        except json.JSONDecodeError as exc:
            print(f"invalid gh run list JSON: {exc}", file=sys.stderr)
            return 1
        ok, msg = verify_ci(runs, args.commit)
        print(msg, file=sys.stdout if ok else sys.stderr)
        return 0 if ok else 1

    if args.cmd == "resolve-health-timeout":
        try:
            print(resolve_health_timeout(args.has_migration, args.override))
        except ValueError as exc:
            print(str(exc), file=sys.stderr)
            return 1
        return 0

    if args.cmd == "check-health-payload":
        code, msg = check_health_payload(sys.stdin.read(), args.expected_build_id)
        print(msg, file=sys.stdout if code == 0 else sys.stderr)
        return code

    if args.cmd == "select-rollback":
        code, payload, msg = select_rollback(
            sys.stdin.read(),
            args.after_db_restore,
            locked_target_sha=args.locked_target_sha,
            locked_build_id=args.locked_build_id,
            locked_from_sha=args.locked_from_sha,
        )
        if code != 0:
            print(msg, file=sys.stderr)
            return code
        print(json.dumps(payload, ensure_ascii=False))
        return 0

    if args.cmd == "extract-protocol-version":
        print(extract_protocol_version(args.path))
        return 0

    if args.cmd == "format-ledger-entry":
        print(json.dumps(format_ledger_entry(args), ensure_ascii=False))
        return 0

    if args.cmd == "format-status":
        raw_ledger = args.ledger_file.read_text(encoding="utf-8") if args.ledger_file.is_file() else ""
        print(format_status(raw_ledger, args.last_sha, args.health, args.behind_count))
        return 0

    if args.cmd == "resolve-backup-keep":
        try:
            print(resolve_backup_keep(args.value))
        except ValueError as exc:
            print(str(exc), file=sys.stderr)
            return 1
        return 0

    if args.cmd == "prune-pre-release-backups":
        try:
            if args.config_b64:
                cfg = json.loads(base64.b64decode(args.config_b64).decode("utf-8"))
                if not isinstance(cfg, dict):
                    raise ValueError("--config-b64 must decode to a JSON object")
                raw_dir = cfg.get("backups_dir")
                if not isinstance(raw_dir, str) or not raw_dir.strip():
                    raise ValueError("config.backups_dir must be a non-empty string")
                backups_dir = Path(raw_dir)
                raw_keep = cfg.get("keep", DEFAULT_PRE_RELEASE_BACKUP_KEEP)
                if isinstance(raw_keep, bool) or not isinstance(raw_keep, (int, str)):
                    raise ValueError(
                        f"DEPLOY_PRE_RELEASE_BACKUP_KEEP must be a positive integer, got: {raw_keep!r}"
                    )
                keep = resolve_backup_keep(str(raw_keep))
                raw_protect = cfg.get("protect", [])
                if not isinstance(raw_protect, list) or not all(
                    isinstance(x, str) for x in raw_protect
                ):
                    raise ValueError("config.protect must be a list of strings")
                protect = raw_protect
                dry_run = cfg.get("dry_run", False)
                if not isinstance(dry_run, bool):
                    raise ValueError("config.dry_run must be a boolean")
            else:
                if args.backups_dir is None:
                    raise ValueError("--backups-dir or --config-b64 is required")
                backups_dir = args.backups_dir
                keep = resolve_backup_keep(args.keep)
                protect = args.protect
                dry_run = args.dry_run
        except (ValueError, json.JSONDecodeError, UnicodeDecodeError) as exc:
            print(str(exc), file=sys.stderr)
            return 1

        result = prune_pre_release_backups(
            backups_dir=backups_dir,
            keep=keep,
            protect=protect,
            dry_run=dry_run,
        )
        print(json.dumps(result, ensure_ascii=False, separators=(",", ":")))
        if result["errors"]:
            for err in result["errors"]:
                print(
                    f"failed to delete {err['name']}: {err['error']}",
                    file=sys.stderr,
                )
            return 1
        return 0

    return 2


if __name__ == "__main__":
    sys.exit(main())
