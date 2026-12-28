"""Strictly bind one migration attempt to its pre-cutover record, without rewriting history."""

import re


def selected_snapshot(entries, prev, target, *, preparing=False):
    records = [(i, e["migration_snapshot"]) for i, e in enumerate(entries) if "migration_snapshot" in e
               and e["migration_snapshot"].get("target_sha") == target]
    if len(records) != 1:
        raise ValueError("missing or conflicting migration snapshot evidence")
    idx, doc = records[0]
    if set(entries[idx]) != {"migration_snapshot"} or doc["prev_sha"] != prev:
        raise ValueError("conflicting migration snapshot source")
    baselines = [i for i, row in enumerate(entries) if row.get("result") == "succeeded"
                 and row.get("target_sha") == prev]
    baseline = baselines[-1] if baselines else -1
    if baseline >= idx:
        raise ValueError("snapshot belongs to an earlier deployment")
    seen = {doc["attempt"]}
    early = []
    successes = 0
    for i in range(baseline + 1, len(entries)):
        row = entries[i]
        if i == idx:
            continue
        if (row.get("action") != "deploy" or row.get("target_sha") != target or row.get("prev_sha") != prev
                or row.get("has_migration") is not True or row.get("result") not in ("failed", "succeeded")
                or row.get("short_sha") != target[:12] or row.get("build_id") != target[:12] + "-linux-x86_64"):
            raise ValueError("conflicting deployment in migration history")
        attempt = row.get("snapshot_attempt")
        if i < idx:
            if (row["result"] != "failed" or row.get("snapshot_phase") != "before_backup"
                    or row["pre_migration_backup"] is not None or not re.fullmatch("[a-f0-9]{32}", attempt or "")
                    or attempt in seen):
                raise ValueError("unproven early migration failure")
            seen.add(attempt)
            early.append(i)
        else:
            if (row.get("pre_migration_backup") != doc["path"] or attempt != doc["attempt"]
                    or row.get("snapshot_sha256") != doc["sha256"] or row.get("snapshot_phase") != "verified"
                    or (row["result"] == "failed" and successes)):
                raise ValueError("deployment does not match the current migration snapshot")
            successes += row["result"] == "succeeded"
    if early and not preparing and not successes:
        raise ValueError("cannot establish a unique successful retry")
    return doc, early


def normalize_attempts(entries, target=None):
    """Strip only proven pre-backup failures from the *selection view* of the current pair."""
    latest = next((r for r in reversed(entries) if r.get("result") == "succeeded"), None)
    if latest is None:
        return entries
    current = latest["target_sha"]
    if target and target != current:
        return entries
    if any(e.get("migration_snapshot", {}).get("target_sha") == current for e in entries):
        doc, early = selected_snapshot(entries, latest["prev_sha"], current)
        if latest.get("pre_migration_backup") != doc["path"]:
            raise ValueError("latest release does not own its snapshot")
        return [row for i, row in enumerate(entries) if i not in early]
    return entries
