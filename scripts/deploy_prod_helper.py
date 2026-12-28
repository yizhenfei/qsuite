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
        return name in {"sqlite.rs", "migration.rs"} or fnmatch.fnmatch(name, "*schema*.sql")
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


def _validate_ledger_entry_strict(entry: dict[str, Any], label: str) -> str:
    raw_tsha = entry.get("target_sha")
    if type(raw_tsha) is not str or not re.fullmatch(
        r"[0-9a-f]{40}|[0-9a-f]{64}", raw_tsha.strip()
    ):
        return f"{label}: target_sha 非法或缺失（须为完整 40/64 位小写 hex）: {raw_tsha!r}"
    tsha = raw_tsha.strip()

    raw_short = entry.get("short_sha")
    if type(raw_short) is not str or not raw_short.strip():
        return f"{label}: 缺少或非字符串 short_sha"
    short = raw_short.strip()
    if (
        not re.fullmatch(r"[0-9a-f]{7,64}", short)
        or len(short) > len(tsha)
        or not tsha.startswith(short)
    ):
        return f"{label}: short_sha ({short!r}) 不是 target_sha ({tsha!r}) 的严格前缀"

    raw_action = entry.get("action")
    if raw_action is not None and (
        type(raw_action) is not str or raw_action.strip() not in ("deploy", "rollback")
    ):
        return f"{label}: 非法或无法识别的 action ({raw_action!r})，仅允许 deploy/rollback"

    raw_bid = entry.get("build_id")
    expected_bid = f"{tsha[:12]}-linux-x86_64"
    if type(raw_bid) is not str or not raw_bid.strip() or raw_bid.strip() != expected_bid:
        return f"{label}: build_id ({raw_bid!r}) 缺失或与 target_sha ({expected_bid!r}) 不一致"

    if "has_migration" not in entry or type(entry["has_migration"]) is not bool:
        return (
            f"{label}: 缺少或存在非布尔 has_migration 字段"
            f"（收到 {entry.get('has_migration')!r}）"
        )

    raw_psha = entry.get("prev_sha")
    if raw_psha is not None and raw_psha != "":
        if type(raw_psha) is not str or not re.fullmatch(
            r"[0-9a-f]{40}|[0-9a-f]{64}", raw_psha.strip()
        ):
            return f"{label}: prev_sha 非法（须为完整 40/64 位小写 hex）: {raw_psha!r}"

    raw_bk = entry.get("pre_migration_backup")
    if raw_bk is not None and type(raw_bk) is not str:
        return f"{label}: pre_migration_backup 必须为字符串或 null，收到 {type(raw_bk).__name__}"
    if entry["has_migration"] is False and isinstance(raw_bk, str) and raw_bk.strip():
        return (
            f"{label}: 台账记录矛盾：has_migration=false 但保留了 pre_migration_backup ({raw_bk!r})"
        )
    return ""


def select_rollback(
    raw_ledger: str,
    after_db_restore: int,
    *,
    locked_target_sha: str = "",
    locked_build_id: str = "",
    locked_from_sha: str = "",
) -> tuple[int, dict[str, Any] | None, str]:
    entries = parse_ledger(raw_ledger)
    latest_succeeded_idx = -1
    for idx in range(len(entries) - 1, -1, -1):
        if entries[idx].get("result") == "succeeded":
            latest_succeeded_idx = idx
            break
    if latest_succeeded_idx < 0:
        return 1, None, "release-history.jsonl 中没有可用的成功发布记录，无法回滚"
    current = entries[latest_succeeded_idx]
    trailing = entries[latest_succeeded_idx + 1:]
    if any("migration_snapshot" in e or (e.get("action") == "deploy" and
            e.get("result") == "failed" and (e.get("has_migration") or current.get("has_migration")))
           for e in trailing):
        return 4, None, "拒绝按上一成功记录回退，存在未完成的迁移尝试"
    if any("migration_snapshot" in e for e in entries):
        if __package__:
            from .migration_history import normalize_attempts
        else:
            from migration_history import normalize_attempts
        try:
            entries = normalize_attempts(entries)
        except (KeyError, ValueError, TypeError, AttributeError) as exc:
            return 4, None, f"拒绝使用矛盾的迁移记录 ({exc})"
        latest_succeeded_idx = len(entries) - len(trailing) - 1

    locked_target = locked_target_sha.strip()
    locked_bid = locked_build_id.strip()
    locked_from = locked_from_sha.strip()
    locked_mode = bool(locked_target or locked_bid or locked_from)

    if locked_mode:
        if not locked_target or not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", locked_target):
            return 4, None, f"锁定回滚模式要求完整 40/64 位小写 --rollback-target SHA，收到: {locked_target_sha!r}"
        expected_bid = f"{locked_target[:12]}-linux-x86_64"
        if locked_bid and locked_bid != expected_bid:
            return 4, None, f"锁定 --rollback-build-id ({locked_bid!r}) 与 --rollback-target ({expected_bid!r}) 不一致"
        if locked_from and not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", locked_from):
            return 4, None, f"锁定 --rollback-from 必须为完整 40/64 位小写 SHA，收到: {locked_from_sha!r}"

    err_curr = _validate_ledger_entry_strict(current, "latest_succeeded")
    if err_curr:
        return 4, None, f"拒绝执行回滚（{err_curr}）"

    curr_sha_norm = current["target_sha"].strip()
    curr_short_norm = current["short_sha"].strip()
    curr_build_id = current["build_id"].strip()

    prev_sha = current.get("prev_sha")
    if not prev_sha or type(prev_sha) is not str:
        return 1, None, "无上一可回退版本（当前成功记录缺少 prev_sha）"
    prev_sha_norm = prev_sha.strip()
    if not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", prev_sha_norm):
        return 4, None, f"台账记录 prev_sha 非法（须为完整 40/64 位小写 hex）: {prev_sha!r}"
    if prev_sha_norm == curr_sha_norm:
        return 4, None, f"台账记录非法：prev_sha 与 target_sha 相同 ({curr_sha_norm})"

    if locked_mode:
        if locked_from and curr_sha_norm != locked_from:
            return (
                4,
                None,
                f"拒绝重新选版：台账最新成功版本已变为 {curr_sha_norm[:12]}，"
                f"与锁定的待回滚版本 {locked_from[:12]} 不一致",
            )
        if prev_sha_norm != locked_target:
            return (
                4,
                None,
                f"拒绝重新选版：台账当前上一版本为 {prev_sha_norm[:12]}，"
                f"与锁定的回滚目标 {locked_target[:12]} 不一致",
            )

    # 校验紧邻 C 之前的前序成功基线记录 B（防前条 B 尾部错配或缺失必填字段）。
    # 同 SHA --force-redeploy 会在台账中产生多条连续的 target_sha==C、prev_sha==B 成功记录：
    # 逐条严格校验这些同 SHA 重发记录并确认其 action=='deploy' 与 prev_sha 一致后，定位其前的上一不同健康版本 B。
    prev_succeeded_idx = -1
    for idx_prev in range(latest_succeeded_idx - 1, -1, -1):
        if entries[idx_prev].get("result") != "succeeded":
            continue
        pe_cand = entries[idx_prev]
        err_cand = _validate_ledger_entry_strict(pe_cand, f"prior_baseline[{idx_prev}]")
        if err_cand:
            return 4, None, f"拒绝执行回滚（{err_cand}）"
        pt_cand = pe_cand["target_sha"].strip()
        if pt_cand == curr_sha_norm:
            cand_action = "deploy" if pe_cand.get("action") is None else pe_cand["action"].strip()
            if cand_action != "deploy":
                return (
                    4,
                    None,
                    f"拒绝执行回滚：同版本中间成功记录[{idx_prev}] action={cand_action!r} 非 deploy",
                )
            cand_prev = pe_cand.get("prev_sha")
            cand_prev_norm = cand_prev.strip() if type(cand_prev) is str else ""
            if cand_prev_norm != prev_sha_norm:
                return (
                    4,
                    None,
                    f"拒绝执行回滚：同版本重发记录[{idx_prev}] prev_sha ({cand_prev_norm}) "
                    f"与当前记录 prev_sha ({prev_sha_norm}) 不一致",
                )
            continue
        prev_succeeded_idx = idx_prev
        break
    if prev_succeeded_idx >= 0:
        pe_imm = entries[prev_succeeded_idx]
        pt_imm = pe_imm["target_sha"].strip()
        if pt_imm != prev_sha_norm:
            return (
                4,
                None,
                f"拒绝执行回滚：紧邻前序成功基线记录 target_sha ({pt_imm}) 与当前记录 prev_sha ({prev_sha_norm}) 不一致",
            )

    # 扫描所有与 B 同 12 位前缀或完整 SHA 匹配的前序成功记录，杜绝前 12 位撞前缀尾部错配
    prior_b_idx = prev_succeeded_idx
    for idx_p in range(latest_succeeded_idx):
        pe = entries[idx_p]
        if pe.get("result") != "succeeded":
            continue
        raw_pt = pe.get("target_sha")
        pt = raw_pt.strip() if type(raw_pt) is str else ""
        if pt == prev_sha_norm or pt[:12] == prev_sha_norm[:12]:
            err_pb = _validate_ledger_entry_strict(pe, f"prior_baseline[{idx_p}]")
            if err_pb:
                return 4, None, f"拒绝执行回滚（{err_pb}）"
            if pt != prev_sha_norm:
                return (
                    4,
                    None,
                    f"拒绝执行回滚：前序基线记录[{idx_p}] target_sha ({pt}) 与 prev_sha ({prev_sha_norm}) 冲突",
                )
            prior_b_idx = idx_p

    # 扫描自前序 B 之后的全部连续 B->C 记录：严禁静默跳过任何未知 action 的 succeeded 记录！
    bc_group = []
    for idx_g, ge in enumerate(entries[prior_b_idx + 1 : latest_succeeded_idx + 1]):
        is_succeeded = ge.get("result") == "succeeded"
        if is_succeeded:
            err_g = _validate_ledger_entry_strict(ge, f"bc_group[{idx_g}]")
            if err_g:
                return 4, None, f"拒绝执行回滚（{err_g}）"
        action_raw = ge.get("action")
        action_str = (
            "deploy"
            if action_raw is None
            else (action_raw.strip().lower() if type(action_raw) is str else "")
        )
        if (
            action_str == "deploy"
            and str(ge.get("target_sha") or "").strip() == curr_sha_norm
            and str(ge.get("prev_sha") or "").strip() == prev_sha_norm
        ):
            if not is_succeeded:
                err_g = _validate_ledger_entry_strict(ge, f"bc_group[{idx_g}]")
                if err_g:
                    return 4, None, f"拒绝执行回滚（{err_g}）"
            bc_group.append(ge)
    if len(bc_group) > 1:
        if len({ge["has_migration"] for ge in bc_group}) > 1:
            return 4, None, "拒绝执行回滚：同一 B->C 连续部署记录存在互相矛盾的 has_migration 值"
        if len({str(ge.get("pre_migration_backup") or "").strip() for ge in bc_group}) > 1:
            return 4, None, "拒绝执行回滚：同一 B->C 连续部署记录存在互相矛盾的 pre_migration_backup 值"

    has_migration = current["has_migration"]
    backup = current.get("pre_migration_backup")
    if has_migration and after_db_restore != 1:
        backup_hint = backup if backup else "<pre-migration backup path missing>"
        msg = "\n".join(
            [
                f"拒绝执行裸镜像回滚：当前版本 {curr_short_norm} 含 SQLite Schema 迁移（has_migration=true）。",
                "旧版二进制打开新版 Schema 会被 schema_migrations 校验拒启。请选择以下合规恢复路径：",
                "  1. 首选（Roll-Forward）：创建 hotfix 分支提 PR 合入 main，通过 CI 后执行 scripts/deploy-prod.sh 向前修复。",
                f"  2. 迁移事故走 ops/release-agent/rollback.py 核验最终点 {backup_hint}、原库与 WAL、SHM 和外部依赖，缺证时保全现场。",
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
            "current_short": curr_short_norm,
            "current_build_id": curr_build_id,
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
    entries = [row for row in parse_ledger(raw_ledger) if "migration_snapshot" not in row]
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


DEFAULT_PRE_RELEASE_BACKUP_KEEP = 1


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


DEFAULT_HOST_PRUNE_REPOS: tuple[str, ...] = (
    "127.0.0.1:5000/qsuite",
    "127.0.0.1:5000/qsuite-worker",
)

FULL_HEX_SHA_RE = re.compile(r"^[0-9a-f]{40}$|^[0-9a-f]{64}$")
SHA_TAG_RE = re.compile(r"^[0-9a-f]{12}$|^[0-9a-f]{40}$|^[0-9a-f]{64}$")
SHORT_HEX_SHA_RE = re.compile(r"^[0-9a-f]{7,64}$")
CURRENT_RELEASE_SCHEMA_VERSION = 1
ACTIVE_RELEASE_STAGES: tuple[str, ...] = (
    "preflight",
    "building",
    "backing_up",
    "cutting_over",
    "observing",
    "cli_updating",
)
TERMINAL_RELEASE_STAGES: tuple[str, ...] = (
    "succeeded",
    "rolled_back",
    "halted",
)
RELEASE_STAGES: frozenset[str] = frozenset(ACTIVE_RELEASE_STAGES + TERMINAL_RELEASE_STAGES)
SAFE_RELEASE_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
SAFE_BUILD_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
RFC3339_TS_RE = re.compile(
    r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,9})?(?:Z|[+-](?:[01]\d|2[0-3]):[0-5]\d)$"
)
SENSITIVE_ID_SUBSTRINGS: tuple[str, ...] = (
    "password",
    "passwd",
    "secret",
    "token",
    "api_key",
    "apikey",
    "bearer",
    "private_key",
    "credential",
    "authorization",
)

_SENSITIVE_KV_RE = re.compile(
    r"(?i)(?:[A-Za-z0-9_.-]*[_-])?("
    r"password|passwd|pwd|token|secret|api[_-]?key|access[_-]?key|private[_-]?key|"
    r"auth[_-]?token|session[_-]?secret|tushare[_-]?token|authorization|cookie|credential|dsn"
    r")(?:[_-][A-Za-z0-9_.-]*)?([\"']?\s*[:=]\s*)(?:(?:Bearer|Basic|Token|Digest)\s+)?"
    r"(?:\"(?:\\.|[^\"\\])*\"|'(?:\\.|[^'\\])*'|[^\s,;)\]}，；。：（）【】《》、！？“”‘’]+)"
)
_AUTH_SCHEME_RE = re.compile(
    r"(?i)\b(Bearer|Basic)(\s+)(?:\"(?:\\.|[^\"\\])*\"|'(?:\\.|[^'\\])*'|[^\s,;)\]}\"'，；。：（）【】《》、！？“”‘’]+)"
)
_QUOTED_ABS_PATH_RE = re.compile(
    r"([\"'])(?:file://|~/|/[A-Za-z0-9._~+@%-]|[A-Za-z]:[\\/])[^\"']*\1"
)


def _parse_health_build_id(raw_health: str) -> tuple[str, bool]:
    """Return ``(build_id, invalid_payload)`` from raw ``/api/health`` body.

    Empty body yields ``("", False)`` (unreachable/absent); non-empty invalid JSON or
    missing/non-string/empty ``build_id`` yields ``("", True)``.
    """
    text = (raw_health or "").strip()
    if not text:
        return "", False
    try:
        doc = json.loads(text)
    except json.JSONDecodeError:
        return "", True
    if not isinstance(doc, dict):
        return "", True
    bid = doc.get("build_id")
    if not isinstance(bid, str) or not bid.strip():
        return "", True
    return bid.strip(), False


def _extract_health_build_id(raw_health: str) -> str:
    bid, _ = _parse_health_build_id(raw_health)
    return bid


def _health_build_id_matches_version(
    raw_build_id: str, short_12: str, full_sha: str = ""
) -> bool:
    """Verify full build_id identity (NEVER matching only the first 12 chars of a longer SHA)."""
    bid = raw_build_id.strip().lower()
    s12 = short_12.strip().lower()[:12]
    full = full_sha.strip().lower()
    if not bid or not s12:
        return False
    if "-" in bid:
        sha_part, suffix = bid.split("-", 1)
        if suffix != "linux-x86_64":
            return False
        return _sha_tag_matches_version(sha_part, s12, full)
    return _sha_tag_matches_version(bid, s12, full)


def _sha_tag_matches_version(tag: str, short_12: str, full_sha: str = "") -> bool:
    """Return True if a 12/40/64-char hex SHA tag identifies the same commit."""
    t = tag.strip().lower()
    s12 = short_12.strip().lower()[:12]
    full = full_sha.strip().lower()
    if not s12 or not SHA_TAG_RE.fullmatch(t):
        return False
    if full and FULL_HEX_SHA_RE.fullmatch(full):
        if len(t) == 12:
            return t == full[:12]
        if len(t) == len(full):
            return t == full
        if len(t) < len(full):
            return full.startswith(t)
        return t.startswith(full)
    return t.startswith(s12)


def resolve_prev_healthy_version(
    raw_ledger: str,
    last_deployed_sha: str,
    current_short: str,
    *,
    current_sha: str = "",
    live_health_short: str = "",
    health_payload_invalid: bool = False,
    require_health: bool = False,
) -> dict[str, Any]:
    """Resolve the newest distinct succeeded version strictly from full ``target_sha`` or
    ``.last_deployed_sha`` (NEVER trusting ``short_sha``), verify strict 3-source identity
    across ledger, ``.last_deployed_sha``, and live ``/api/health`` ``build_id``, and
    report inherited migration metadata for same-SHA ``--force-redeploy``.

    CRITICAL INVARIANT (Ledger-First):
    Parses the ledger FIRST before validating ``.last_deployed_sha`` or ``/api/health``.
    In EVERY unreliable/conflict/early-return branch (invalid/truncated/missing
    ``.last_deployed_sha``, unreachable/invalid/mismatched ``/api/health``, 3-source
    conflict), ``reliable`` is ``False`` and ``prev_sha``/``prev_short`` are empty
    (so Docker & backup cleanup fail-closed skip), while ``ledger_prev_sha``,
    ``inherit_has_migration``, and ``inherit_backup_path`` are ALWAYS preserved from
    the verifiable ledger so rollback chains are never lost.
    """
    def _fail(
        reason: str,
        *,
        ledger_prev: str = "",
        inherit_mig: bool = False,
        inherit_bk: str = "",
    ) -> dict[str, Any]:
        return {
            "prev_sha": "",
            "prev_short": "",
            "ledger_prev_sha": ledger_prev,
            "reliable": False,
            "reason": reason,
            "inherit_has_migration": inherit_mig,
            "inherit_backup_path": inherit_bk,
        }

    curr_short = current_short.strip().lower()
    curr_full = current_sha.strip().lower()
    if not curr_short or not SHORT_HEX_SHA_RE.fullmatch(curr_short):
        return _fail("invalid_current_short")
    if curr_full and not FULL_HEX_SHA_RE.fullmatch(curr_full):
        return _fail("invalid_current_sha")

    # Step 1: Parse verifiable ledger state FIRST (independent of .last_deployed_sha / /api/health).
    entries: list[dict[str, Any]] = []
    ledger_error = ""
    for raw_line in raw_ledger.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        try:
            doc = json.loads(line)
        except json.JSONDecodeError:
            ledger_error = "corrupt_ledger_json"
            break
        if not isinstance(doc, dict):
            ledger_error = "corrupt_ledger_entry"
            break
        entries.append(doc)

    succeeded_seen = False
    latest_succeeded_sha = ""
    distinct_prev_sha = ""
    same_sha_prev_fallback = ""
    inherit_has_migration = False
    inherit_backup_path = ""

    if not ledger_error:
        for entry in reversed(entries):
            if entry.get("result") != "succeeded":
                continue
            raw_action = entry.get("action")
            if raw_action is not None and (
                type(raw_action) is not str or raw_action.strip() not in ("deploy", "rollback")
            ):
                ledger_error = "unrecognized_action_in_ledger"
                break
            raw_tsha = entry.get("target_sha")
            if type(raw_tsha) is not str or not FULL_HEX_SHA_RE.fullmatch(raw_tsha.strip()):
                ledger_error = "invalid_target_sha_in_ledger"
                break
            tsha = raw_tsha.strip()
            cand_short = tsha[:12]
            if not succeeded_seen:
                succeeded_seen = True
                latest_succeeded_sha = tsha
            if cand_short != curr_short and (not curr_full or tsha != curr_full):
                distinct_prev_sha = tsha
                break
            # Same-SHA --force-redeploy: collect migration chain & prev_sha from contiguous C entries.
            if entry.get("has_migration") is True:
                inherit_has_migration = True
                raw_bk = entry.get("pre_migration_backup")
                if isinstance(raw_bk, str) and raw_bk.strip() and not inherit_backup_path:
                    inherit_backup_path = raw_bk.strip()
            if not same_sha_prev_fallback:
                raw_psha = entry.get("prev_sha")
                if (
                    type(raw_psha) is str
                    and FULL_HEX_SHA_RE.fullmatch(raw_psha.strip())
                    and raw_psha.strip()[:12] != curr_short
                    and (not curr_full or raw_psha.strip() != curr_full)
                ):
                    same_sha_prev_fallback = raw_psha.strip()

    resolved_ledger_prev = distinct_prev_sha or same_sha_prev_fallback

    # Step 2: Fail-closed on ledger errors while preserving any already-extracted chain.
    if ledger_error:
        return _fail(
            ledger_error,
            ledger_prev=resolved_ledger_prev,
            inherit_mig=inherit_has_migration,
            inherit_bk=inherit_backup_path,
        )

    # Step 3: Validate .last_deployed_sha and /api/health (ALWAYS preserving ledger chain on failure).
    last_norm = last_deployed_sha.strip().lower()
    if last_norm and not SHA_TAG_RE.fullmatch(last_norm):
        return _fail(
            "invalid_last_deployed_sha",
            ledger_prev=resolved_ledger_prev,
            inherit_mig=inherit_has_migration,
            inherit_bk=inherit_backup_path,
        )

    health_bid = live_health_short.strip()
    if health_payload_invalid:
        return _fail(
            "invalid_health_payload",
            ledger_prev=resolved_ledger_prev,
            inherit_mig=inherit_has_migration,
            inherit_bk=inherit_backup_path,
        )
    if require_health and not health_bid:
        return _fail(
            "health_unreachable",
            ledger_prev=resolved_ledger_prev,
            inherit_mig=inherit_has_migration,
            inherit_bk=inherit_backup_path,
        )

    def _sources_consistent(
        expected_live_short: str,
        expected_live_full: str,
    ) -> str | None:
        if not last_norm:
            return "missing_last_deployed_sha"
        if not _sha_tag_matches_version(last_norm, expected_live_short, expected_live_full):
            return "prev_source_mismatch_last_deployed_sha"
        if health_bid and not _health_build_id_matches_version(
            health_bid, expected_live_short, expected_live_full
        ):
            return "prev_source_mismatch_live_health"
        return None

    if succeeded_seen:
        expected_live_full = latest_succeeded_sha
        expected_live_short = latest_succeeded_sha[:12]
        conflict = _sources_consistent(expected_live_short, expected_live_full)
        if conflict:
            return _fail(
                conflict,
                ledger_prev=resolved_ledger_prev,
                inherit_mig=inherit_has_migration,
                inherit_bk=inherit_backup_path,
            )
        if not resolved_ledger_prev:
            return _fail(
                "no_prior_healthy_version",
                ledger_prev="",
                inherit_mig=inherit_has_migration,
                inherit_bk=inherit_backup_path,
            )
        reason = "ledger" if distinct_prev_sha else "ledger_prev_sha"
        return {
            "prev_sha": resolved_ledger_prev,
            "prev_short": resolved_ledger_prev[:12],
            "ledger_prev_sha": resolved_ledger_prev,
            "reliable": True,
            "reason": reason,
            "inherit_has_migration": inherit_has_migration,
            "inherit_backup_path": inherit_backup_path,
        }

    # Empty ledger fallback: use .last_deployed_sha when distinct from current & consistent with health.
    if last_norm and last_norm[:12] != curr_short:
        last_full = last_norm if FULL_HEX_SHA_RE.fullmatch(last_norm) else ""
        if health_bid and not _health_build_id_matches_version(
            health_bid, last_norm[:12], last_full
        ):
            return _fail("prev_source_mismatch_live_health", ledger_prev=last_full)
        return {
            "prev_sha": last_full,
            "prev_short": last_norm[:12],
            "ledger_prev_sha": last_full,
            "reliable": True,
            "reason": "last_deployed_sha",
            "inherit_has_migration": False,
            "inherit_backup_path": "",
        }

    return _fail("no_prior_healthy_version")


def resolve_prev_healthy_short(
    raw_ledger: str,
    last_deployed_sha: str,
    current_short: str,
) -> str:
    """Return the verified 12-char previous healthy short SHA, or empty string if unreliable."""
    resolved = resolve_prev_healthy_version(raw_ledger, last_deployed_sha, current_short)
    return str(resolved["prev_short"]) if resolved["reliable"] else ""


def select_host_images_to_prune(
    image_lines: list[str],
    *,
    current_sha: str,
    current_full_sha: str = "",
    prev_healthy_short: str = "",
    prev_full_sha: str = "",
    require_prev_healthy: bool = True,
    target_repos: tuple[str, ...] = DEFAULT_HOST_PRUNE_REPOS,
    protected_image_ids: set[str] | None = None,
) -> dict[str, Any]:
    """Select only obsolete SHA-tagged refs under the allowlisted QSuite repos.

    Strictly protects:
    - Any repository outside ``target_repos`` (base images, ``registry:2``, unrelated images).
    - Non-SHA custom tags (e.g. ``latest``, ``stable``, ``canary``, ``v1.2.3``).
    - All equivalent 12/40/64-char SHA alias tags for ``current`` and verified ``prev``.
    - Any image whose Image ID matches a running container OR any protected ref (two-pass).
    - Fail-closed when ``prev`` cannot be reliably verified.
    """
    curr = current_sha.strip().lower()
    if not curr or not SHA_TAG_RE.fullmatch(curr):
        raise ValueError(f"current_sha must be a valid lowercase hex SHA tag, got: {current_sha!r}")
    curr_full = current_full_sha.strip().lower()
    if curr_full and not FULL_HEX_SHA_RE.fullmatch(curr_full):
        raise ValueError(f"current_full_sha must be a valid 40/64 hex SHA, got: {current_full_sha!r}")
    if not curr_full and FULL_HEX_SHA_RE.fullmatch(curr):
        curr_full = curr
    curr_short = curr[:12]

    prev = prev_healthy_short.strip().lower()
    prev_full = prev_full_sha.strip().lower()
    if prev and not SHA_TAG_RE.fullmatch(prev):
        return {
            "prune_refs": [],
            "kept_refs": [],
            "skipped_unmanaged": 0,
            "protected_tags": ["latest", curr_short],
            "skipped_reason": "invalid_prev_healthy_short",
        }
    if prev_full and not FULL_HEX_SHA_RE.fullmatch(prev_full):
        return {
            "prune_refs": [],
            "kept_refs": [],
            "skipped_unmanaged": 0,
            "protected_tags": ["latest", curr_short],
            "skipped_reason": "invalid_prev_full_sha",
        }
    if not prev_full and prev and FULL_HEX_SHA_RE.fullmatch(prev):
        prev_full = prev
    prev_short = prev[:12] if prev else (prev_full[:12] if prev_full else "")
    if require_prev_healthy and not prev_short:
        return {
            "prune_refs": [],
            "kept_refs": [],
            "skipped_unmanaged": 0,
            "protected_tags": ["latest", curr_short],
            "skipped_reason": "unverified_prev_healthy",
        }

    allowed_repos = frozenset(r.strip() for r in target_repos if r.strip())
    protected_ids = {pid.strip() for pid in (protected_image_ids or set()) if pid.strip()}
    protected_tags_summary = {"latest", curr_short}
    if curr_full:
        protected_tags_summary.add(curr_full)
    if prev_short:
        protected_tags_summary.add(prev_short)
    if prev_full:
        protected_tags_summary.add(prev_full)

    parsed_rows: list[tuple[str, str, str, bool]] = []
    skipped_unmanaged = 0

    # Pass 1: identify all directly protected refs and expand protected_ids with their Image IDs.
    for raw_line in image_lines:
        line = raw_line.strip()
        if not line:
            continue
        parts = line.split("\t")
        if len(parts) < 3:
            continue
        repo, tag, img_id = parts[0].strip(), parts[1].strip(), parts[2].strip()
        if repo not in allowed_repos:
            skipped_unmanaged += 1
            continue
        if not tag or tag == "<none>":
            continue
        is_sha_tag = bool(SHA_TAG_RE.fullmatch(tag))
        directly_protected = (
            (not is_sha_tag)
            or _sha_tag_matches_version(tag, curr_short, curr_full)
            or (bool(prev_short) and _sha_tag_matches_version(tag, prev_short, prev_full))
        )
        if directly_protected and img_id:
            protected_ids.add(img_id)
        parsed_rows.append((repo, tag, img_id, directly_protected))

    # Pass 2: protect any ref directly protected OR sharing a protected Image ID.
    prune_refs: list[str] = []
    kept_refs: list[str] = []
    seen_prune: set[str] = set()
    seen_kept: set[str] = set()

    for repo, tag, img_id, directly_protected in parsed_rows:
        ref = f"{repo}:{tag}"
        if directly_protected or (img_id and img_id in protected_ids):
            if ref not in seen_kept:
                seen_kept.add(ref)
                kept_refs.append(ref)
        else:
            if ref not in seen_prune:
                seen_prune.add(ref)
                prune_refs.append(ref)

    return {
        "prune_refs": prune_refs,
        "kept_refs": kept_refs,
        "skipped_unmanaged": skipped_unmanaged,
        "protected_tags": sorted(protected_tags_summary),
        "skipped_reason": None,
    }


_CJK_PUNCT = frozenset("，；。：（）【】《》、！？“”‘’")
_HARD_SPAN_STOPS = frozenset("\r\n,;\"'`<>{}") | _CJK_PUNCT
_MAX_PATH_SPAN_CHARS = 4096


def _is_cjk_or_non_ascii_word(ch: str) -> bool:
    return ord(ch) >= 128 and ch not in _CJK_PUNCT


def _path_prefix_len_at(text: str, i: int) -> int:
    n = len(text)
    if i >= n:
        return 0
    invalid_next = " \t\r\n()[]{}'\"`,;<>"
    if text[i : i + 7].lower() == "file://":
        return 7
    if (
        text[i] == "~"
        and i + 2 < n
        and text[i + 1] == "/"
        and text[i + 2] not in invalid_next
        and text[i + 2] not in _CJK_PUNCT
    ):
        return 2
    if (
        text[i].isascii()
        and text[i].isalpha()
        and i + 3 < n
        and text[i + 1] == ":"
        and text[i + 2] in ("\\", "/")
        and text[i + 3] not in invalid_next
        and text[i + 3] not in _CJK_PUNCT
    ):
        return 3
    if (
        text[i] == "/"
        and i + 1 < n
        and text[i + 1] != "/"
        and text[i + 1] not in invalid_next
        and text[i + 1] not in _CJK_PUNCT
    ):
        return 1
    return 0


def _is_path_start_boundary(text: str, i: int) -> bool:
    if i == 0:
        return True
    prev = text[i - 1]
    if ord(prev) >= 128:
        return True
    return prev in " \t\r\n([{\"'`=:,;<"


def _is_colon_prose_delim(text: str, i: int) -> bool:
    return text[i] == ":" and (i + 1 == len(text) or text[i + 1] in (" ", "\t", "\r", "\n"))


def _starts_next_path_or_kv_after_ws(text: str, ws_pos: int) -> bool:
    n = len(text)
    nxt = ws_pos
    while nxt < n and text[nxt] in (" ", "\t"):
        nxt += 1
    if nxt >= n:
        return True
    if _path_prefix_len_at(text, nxt) > 0:
        return True
    if text[nxt : nxt + 10] == "[REDACTED]":
        return True
    for conj in ("and", "or"):
        end_c = nxt + len(conj)
        if text[nxt:end_c].lower() == conj and end_c < n and text[end_c] in (" ", "\t"):
            after = end_c
            while after < n and text[after] in (" ", "\t"):
                after += 1
            if after < n and _path_prefix_len_at(text, after) > 0:
                return True
    # Stop before redacted secret KV fragment like `Authorization: [REDACTED]` or `token=[REDACTED]`
    t_end = nxt
    hit_colon_prose = False
    while t_end < n and text[t_end] not in " \t\r\n,;\"'`<>(){}[]":
        if _is_colon_prose_delim(text, t_end):
            hit_colon_prose = True
            break
        t_end += 1
    tok = text[nxt:t_end]
    if hit_colon_prose:
        has_path_sep = ("/" in tok) or ("\\" in tok)
        has_ext = any(
            tok[k] == "." and k + 1 < len(tok) and tok[k + 1].isascii() and tok[k + 1].isalpha()
            for k in range(1, len(tok))
        )
        if not has_path_sep and not has_ext:
            return True
    if "=" in tok and "?" not in tok:
        return True
    if tok.lower() in ("bearer", "basic") and t_end < n and text[t_end] in (" ", "\t"):
        after = t_end
        while after < n and text[after] in (" ", "\t"):
            after += 1
        if text[after : after + 10] == "[REDACTED]":
            return True
    return False


def _consume_leaf_segment(text: str, pos: int, limit: int) -> int:
    """Consume a single contiguous leaf segment after a path separator (no spaces)."""
    if pos >= limit:
        return pos
    starts_non_ascii = _is_cjk_or_non_ascii_word(text[pos])
    i = pos
    pdepth = 0
    bdepth = 0
    while i < limit:
        c = text[i]
        if c in (" ", "\t") or c in _HARD_SPAN_STOPS or _is_colon_prose_delim(text, i):
            break
        if c == "(":
            pdepth += 1
            i += 1
        elif c == ")":
            if pdepth > 0:
                pdepth -= 1
                i += 1
            else:
                break
        elif c == "[":
            bdepth += 1
            i += 1
        elif c == "]":
            if bdepth > 0:
                bdepth -= 1
                i += 1
            else:
                break
        elif not starts_non_ascii and _is_cjk_or_non_ascii_word(c) and pdepth == 0 and bdepth == 0:
            # ASCII path leaf followed immediately by Chinese prose (e.g. `/data/backup完成`).
            break
        else:
            i += 1
    return i


def _match_ext_anchor_at_dot(text: str, dot_pos: int, limit: int) -> int:
    """If ``text[dot_pos]`` starts a valid file extension anchor (e.g. ``.db?mode=ro:42``),
    return the exclusive end index; otherwise return 0."""
    if dot_pos <= 0 or dot_pos + 1 >= limit or text[dot_pos] != ".":
        return 0
    prev = text[dot_pos - 1]
    if prev in " \t\r\n/\\:;,'\"`<>({[":
        return 0
    ext_start = dot_pos + 1
    if not (text[ext_start].isascii() and text[ext_start].isalpha()):
        return 0
    ext_end = ext_start
    while ext_end < limit and ext_end - ext_start < 10:
        c = text[ext_end]
        if c.isascii() and (c.isalnum() or (c == "-" and ext_end > ext_start)):
            ext_end += 1
        else:
            break
    while ext_end > ext_start and text[ext_end - 1] == "-":
        ext_end -= 1
    if ext_end == ext_start:
        return 0
    # Extension must end at a clean boundary (or query/frag/line suffix, or compound `.tar.gz`).
    if ext_end < limit:
        nxt = text[ext_end]
        if nxt == ".":
            compound_end = _match_ext_anchor_at_dot(text, ext_end, limit)
            if compound_end > 0:
                return compound_end
            return 0
        if nxt.isascii() and (nxt.isalnum() or nxt == "_"):
            return 0
    end = ext_end
    # Optional ?query / #fragment (no whitespace or hard stops)
    if end < limit and text[end] in ("?", "#"):
        end += 1
        while end < limit:
            c = text[end]
            if (
                c in (" ", "\t")
                or c in _HARD_SPAN_STOPS
                or _is_cjk_or_non_ascii_word(c)
                or _is_colon_prose_delim(text, end)
                or c in (")", "]")
            ):
                break
            end += 1
    # Optional :line or :line:col suffix
    if end + 1 < limit and text[end] == ":" and text[end + 1].isascii() and text[end + 1].isdigit():
        c_end = end + 1
        while c_end < limit and text[c_end].isascii() and text[c_end].isdigit():
            c_end += 1
        if (
            c_end + 1 < limit
            and text[c_end] == ":"
            and text[c_end + 1].isascii()
            and text[c_end + 1].isdigit()
        ):
            c_end += 1
            while c_end < limit and text[c_end].isascii() and text[c_end].isdigit():
                c_end += 1
        end = c_end
    return end


def _is_step_ratio_slash(text: str, slash_pos: int, start: int, limit: int) -> bool:
    """Return True if ``text[slash_pos] == '/'`` is a standalone step ratio like `` 2/4 ``."""
    left = slash_pos - 1
    if left < start or not (text[left].isascii() and text[left].isdigit()):
        return False
    while left >= start and text[left].isascii() and text[left].isdigit():
        left -= 1
    if (
        left >= start
        and text[left] not in (" ", "\t", "(")
        and not _is_cjk_or_non_ascii_word(text[left])
    ):
        return False
    right = slash_pos + 1
    if right >= limit or not (text[right].isascii() and text[right].isdigit()):
        return False
    while right < limit and text[right].isascii() and text[right].isdigit():
        right += 1
    return (
        right == limit
        or text[right] in (" ", "\t", ")", "]", ",", ";")
        or ord(text[right]) >= 128
    )


def _consume_bare_path_forward_anchor(text: str, start: int, prefix_len: int) -> int:
    """Forward-anchor bounded scanner for unquoted POSIX, ~/, file://, and Windows paths."""
    n = len(text)
    max_limit = min(n, start + _MAX_PATH_SPAN_CHARS)

    # Phase 1: Find hard span boundary with balanced inner parens/brackets.
    span_end = start + prefix_len
    pdepth = 0
    bdepth = 0
    while span_end < max_limit:
        c = text[span_end]
        if c in _HARD_SPAN_STOPS or _is_colon_prose_delim(text, span_end):
            break
        if c == "(":
            pdepth += 1
            span_end += 1
        elif c == ")":
            if pdepth > 0:
                pdepth -= 1
                span_end += 1
            else:
                break
        elif c == "[":
            bdepth += 1
            span_end += 1
        elif c == "]":
            if bdepth > 0:
                bdepth -= 1
                span_end += 1
            else:
                break
        elif c in (" ", "\t"):
            if pdepth == 0 and bdepth == 0 and _starts_next_path_or_kv_after_ws(text, span_end):
                break
            span_end += 1
        else:
            span_end += 1

    # Phase 2: Find rightmost valid path anchor inside [start + prefix_len, span_end).
    best_end = _consume_leaf_segment(text, start + prefix_len, span_end)
    i = start + prefix_len
    pdepth = 0
    bdepth = 0
    while i < span_end:
        c = text[i]
        if c == "(":
            pdepth += 1
            i += 1
            continue
        if c == ")":
            if pdepth > 0:
                pdepth -= 1
            i += 1
            continue
        if c == "[":
            bdepth += 1
            i += 1
            continue
        if c == "]":
            if bdepth > 0:
                bdepth -= 1
            i += 1
            continue
        if pdepth == 0 and bdepth == 0:
            if c == "\\" or (c == "/" and not _is_step_ratio_slash(text, i, start, span_end)):
                leaf_end = _consume_leaf_segment(text, i + 1, span_end)
                if leaf_end > best_end:
                    best_end = leaf_end
            elif c == ".":
                ext_end = _match_ext_anchor_at_dot(text, i, span_end)
                if ext_end > best_end:
                    best_end = ext_end
                    i = ext_end
                    continue
        i += 1

    return best_end


def _redact_paths_balanced(text: str) -> str:
    """Redact quoted/unquoted POSIX, ~/, file://, and Windows paths including
    multi-space segments, CJK filenames, and balanced inner parens, preserving prose."""
    text = _QUOTED_ABS_PATH_RE.sub(r"\1<path>\1", text)
    out: list[str] = []
    n = len(text)
    i = 0
    while i < n:
        prefix_len = _path_prefix_len_at(text, i) if _is_path_start_boundary(text, i) else 0
        if prefix_len == 0:
            out.append(text[i])
            i += 1
            continue
        out.append("<path>")
        i = _consume_bare_path_forward_anchor(text, i, prefix_len)
    return "".join(out)


def _sanitize_summary(raw: str | None) -> str | None:
    if raw is None:
        return None
    text = " ".join(str(raw).split()).strip()
    if not text:
        return None
    text = _SENSITIVE_KV_RE.sub(lambda m: f"{m.group(0)[:m.start(2) - m.start(0)]}{m.group(2)}[REDACTED]", text)
    text = _AUTH_SCHEME_RE.sub(r"\1\2[REDACTED]", text)
    text = _redact_paths_balanced(text)
    if len(text) > 240:
        text = text[:237] + "..."
    return text


def _contains_sensitive_identifier(val: str) -> bool:
    lower = val.lower()
    return any(tok in lower for tok in SENSITIVE_ID_SUBSTRINGS)


def validate_release_id(raw: str) -> str:
    val = (raw or "").strip()
    if (
        not val
        or ".." in val
        or not SAFE_RELEASE_ID_RE.fullmatch(val)
        or _contains_sensitive_identifier(val)
    ):
        raise ValueError(
            f"invalid --release-id (must match {SAFE_RELEASE_ID_RE.pattern} without '..' or sensitive tokens): {raw!r}"
        )
    return val


def validate_build_id(raw: str) -> str:
    val = (raw or "").strip()
    if (
        not val
        or ".." in val
        or not SAFE_BUILD_ID_RE.fullmatch(val)
        or _contains_sensitive_identifier(val)
    ):
        raise ValueError(
            f"invalid build_id (must match {SAFE_BUILD_ID_RE.pattern} without '..' or sensitive tokens): {raw!r}"
        )
    return val


def _validate_rfc3339_timestamp(raw: str, name: str) -> str:
    val = (raw or "").strip()
    if not val or not RFC3339_TS_RE.fullmatch(val):
        raise ValueError(f"invalid {name} (must be RFC3339 timestamp): {raw!r}")
    try:
        datetime.fromisoformat(val.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError(f"invalid {name} (unparseable RFC3339 timestamp): {raw!r}") from exc
    return val


def _validate_optional_sha(raw: str, name: str) -> str | None:
    val = (raw or "").strip().lower()
    if not val:
        return None
    if not SHORT_HEX_SHA_RE.fullmatch(val):
        raise ValueError(f"invalid {name} (must be 7..64 lowercase hex): {raw!r}")
    return val


def format_current_release(
    *,
    stage: str,
    action: str = "deploy",
    release_id: str = "",
    target_sha: str = "",
    target_short: str = "",
    target_build_id: str = "",
    from_sha: str = "",
    from_short: str = "",
    has_migration: bool = False,
    started_at: str = "",
    summary: str = "",
) -> dict[str, Any]:
    norm_stage = stage.strip()
    if norm_stage not in RELEASE_STAGES:
        raise ValueError(f"invalid release stage: {stage!r}")
    norm_action = action.strip()
    if norm_action not in {"deploy", "rollback"}:
        raise ValueError(f"invalid release action: {action!r}")
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    start_ts = (
        _validate_rfc3339_timestamp(started_at, "started_at")
        if started_at.strip()
        else now
    )
    t_sha = _validate_optional_sha(target_sha, "target_sha")
    t_short_explicit = _validate_optional_sha(target_short, "target_short")
    t_short = t_short_explicit[:12] if t_short_explicit else (t_sha[:12] if t_sha else None)
    t_bid = (
        validate_build_id(target_build_id)
        if target_build_id.strip()
        else (f"{t_short}-linux-x86_64" if t_short else None)
    )
    f_sha = _validate_optional_sha(from_sha, "from_sha")
    f_short_explicit = _validate_optional_sha(from_short, "from_short")
    f_short = f_short_explicit[:12] if f_short_explicit else (f_sha[:12] if f_sha else None)
    rid = (
        validate_release_id(release_id)
        if release_id.strip()
        else f"{start_ts.replace(':', '').replace('-', '')}-{t_short or 'unknown'}"
    )
    finish_ts = now if norm_stage in TERMINAL_RELEASE_STAGES else None
    return {
        "schema_version": CURRENT_RELEASE_SCHEMA_VERSION,
        "release_id": rid,
        "action": norm_action,
        "stage": norm_stage,
        "target_sha": t_sha,
        "target_short": t_short,
        "target_build_id": t_bid,
        "from_sha": f_sha,
        "from_short": f_short,
        "has_migration": bool(has_migration),
        "started_at": start_ts,
        "updated_at": now,
        "finished_at": finish_ts,
        "observation": None,
        "summary": _sanitize_summary(summary) if summary.strip() else None,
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

    p_prev = sub.add_parser("resolve-prev-healthy-short")
    p_prev.add_argument("--ledger-file", type=Path, required=True)
    p_prev.add_argument("--last-sha", default="")
    p_prev.add_argument("--current-short", required=True)

    p_prev_full = sub.add_parser("resolve-prev-healthy")
    p_prev_full.add_argument("--ledger-file", type=Path, required=True)
    p_prev_full.add_argument("--last-sha", default="")
    p_prev_full.add_argument("--health-file", type=Path, default=None)
    p_prev_full.add_argument("--live-health-short", default="")
    p_prev_full.add_argument("--current-short", required=True)
    p_prev_full.add_argument("--current-sha", default="")

    p_host_prune = sub.add_parser("select-host-images-to-prune")
    p_host_prune.add_argument("--current-sha", required=True)
    p_host_prune.add_argument("--current-full-sha", default="")
    p_host_prune.add_argument("--prev-sha", default="")
    p_host_prune.add_argument("--prev-full-sha", default="")
    p_host_prune.add_argument("--allow-missing-prev", action="store_true")
    p_host_prune.add_argument("--repo", action="append", default=[])
    p_host_prune.add_argument("--protected-image-id", action="append", default=[])

    p_cur_rel = sub.add_parser("format-current-release")
    p_cur_rel.add_argument("--stage", required=True, choices=sorted(RELEASE_STAGES))
    p_cur_rel.add_argument("--action", default="deploy", choices=("deploy", "rollback"))
    p_cur_rel.add_argument("--release-id", default="")
    p_cur_rel.add_argument("--target-sha", default="")
    p_cur_rel.add_argument("--target-short", default="")
    p_cur_rel.add_argument("--target-build-id", default="")
    p_cur_rel.add_argument("--from-sha", default="")
    p_cur_rel.add_argument("--from-short", default="")
    p_cur_rel.add_argument("--has-migration", type=int, choices=(0, 1), default=0)
    p_cur_rel.add_argument("--started-at", default="")
    p_cur_rel.add_argument("--summary", default="")

    p_val_rid = sub.add_parser("validate-release-id")
    p_val_rid.add_argument("--value", required=True)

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

    if args.cmd == "resolve-prev-healthy-short":
        raw_ledger = args.ledger_file.read_text(encoding="utf-8") if args.ledger_file.is_file() else ""
        print(resolve_prev_healthy_short(raw_ledger, args.last_sha, args.current_short))
        return 0

    if args.cmd == "resolve-prev-healthy":
        raw_ledger = args.ledger_file.read_text(encoding="utf-8") if args.ledger_file.is_file() else ""
        health_bid = args.live_health_short
        health_invalid = False
        require_health = False
        if not health_bid and args.health_file is not None:
            require_health = True
            if args.health_file.is_file():
                health_bid, health_invalid = _parse_health_build_id(
                    args.health_file.read_text(encoding="utf-8")
                )
        res = resolve_prev_healthy_version(
            raw_ledger,
            args.last_sha,
            args.current_short,
            current_sha=args.current_sha,
            live_health_short=health_bid,
            health_payload_invalid=health_invalid,
            require_health=require_health,
        )
        print(json.dumps(res, ensure_ascii=False, separators=(",", ":")))
        return 0

    if args.cmd == "select-host-images-to-prune":
        repos = tuple(args.repo) if args.repo else DEFAULT_HOST_PRUNE_REPOS
        try:
            result = select_host_images_to_prune(
                sys.stdin.read().splitlines(),
                current_sha=args.current_sha,
                current_full_sha=args.current_full_sha,
                prev_healthy_short=args.prev_sha,
                prev_full_sha=args.prev_full_sha,
                require_prev_healthy=not args.allow_missing_prev,
                target_repos=repos,
                protected_image_ids=set(args.protected_image_id),
            )
        except ValueError as exc:
            print(str(exc), file=sys.stderr)
            return 1
        print(json.dumps(result, ensure_ascii=False, separators=(",", ":")))
        return 0

    if args.cmd == "format-current-release":
        try:
            payload = format_current_release(
                stage=args.stage,
                action=args.action,
                release_id=args.release_id,
                target_sha=args.target_sha,
                target_short=args.target_short,
                target_build_id=args.target_build_id,
                from_sha=args.from_sha,
                from_short=args.from_short,
                has_migration=bool(args.has_migration),
                started_at=args.started_at,
                summary=args.summary,
            )
        except ValueError as exc:
            print(str(exc), file=sys.stderr)
            return 1
        print(json.dumps(payload, ensure_ascii=False, indent=2))
        return 0

    if args.cmd == "validate-release-id":
        try:
            print(validate_release_id(args.value))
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
