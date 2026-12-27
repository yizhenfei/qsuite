from __future__ import annotations

import json
import os
import sys
from pathlib import Path

import pytest

AGENT_DIR = Path(__file__).resolve().parent.parent
if str(AGENT_DIR) not in sys.path:
    sys.path.insert(0, str(AGENT_DIR))

import state  # noqa: E402


def test_blocked_commits_fifo_cap_at_50(tmp_path: Path) -> None:
    state_file = tmp_path / "release-state.json"
    shas = [f"{i:012x}{'a' * 52}" for i in range(65)]
    for i, sha in enumerate(shas):
        state.record_blocked_commit(
            state_file, sha, reason=f"rollback-{i}", release_id=f"rel-{i}"
        )

    loaded = state.load_release_state(state_file)
    blocked = loaded["blocked_commits"]
    assert len(blocked) == 50
    # Oldest 15 (0..14) evicted; newest 50 (15..64) retained in FIFO order.
    assert blocked[0]["commit"] == shas[15]
    assert blocked[-1]["commit"] == shas[64]
    assert state.is_commit_blocked(loaded, shas[14]) is False
    assert state.is_commit_blocked(loaded, shas[15][:12]) is True
    assert state.is_commit_blocked(loaded, shas[64]) is True

    # Re-recording an existing blocked commit updates it without growing count.
    updated = state.record_blocked_commit(
        state_file, shas[20], reason="updated-reason"
    )
    assert len(updated["blocked_commits"]) == 50
    assert updated["blocked_commits"][-1]["commit"] == shas[20]
    assert updated["blocked_commits"][-1]["reason"] == "updated-reason"


def test_write_bounded_log_enforces_10mib_and_preserves_head_tail(tmp_path: Path) -> None:
    # Verify exact 10 MiB default cap on an 11 MiB log.
    big_log = tmp_path / "deploy.log"
    head_tag = "HEAD_MARKER_BEGIN\n"
    tail_tag = "\nTAIL_MARKER_END"
    body = head_tag + ("x" * (11 * 1024 * 1024)) + tail_tag
    res = state.write_bounded_log(big_log, body)
    assert res["truncated"] is True
    assert res["written_bytes"] <= state.MAX_LOG_BYTES
    assert big_log.stat().st_size <= state.MAX_LOG_BYTES
    content = big_log.read_text(encoding="utf-8")
    assert content.startswith(head_tag)
    assert content.endswith(tail_tag)
    assert "TRUNCATED:" in content

    # Verify UTF-8 safety with multi-byte characters under a small limit.
    utf8_log = tmp_path / "utf8.log"
    utf8_res = state.write_bounded_log(utf8_log, "中文日志内容" * 200, max_bytes=256)
    assert utf8_res["truncated"] is True
    assert utf8_log.stat().st_size <= 256
    # Must decode cleanly as UTF-8.
    decoded = utf8_log.read_text(encoding="utf-8")
    assert "TRUNCATED:" in decoded


def test_append_bounded_jsonl_stays_valid_jsonl_under_limit(tmp_path: Path) -> None:
    obs_file = tmp_path / "observations.jsonl"
    for i in range(40):
        state.append_bounded_jsonl(
            obs_file,
            {"round": i, "payload": "a" * 80},
            max_bytes=1024,
        )
    assert obs_file.stat().st_size <= 1024
    lines = obs_file.read_text(encoding="utf-8").splitlines()
    parsed = [json.loads(ln) for ln in lines]
    assert any(obj.get("_truncated") is True for obj in parsed)
    assert parsed[0]["round"] == 0
    assert parsed[-1]["round"] == 39


def test_gc_run_dirs_keeps_30_verified_and_20_incidents_independently(tmp_path: Path) -> None:
    runs_root = tmp_path / "runs"
    runs_root.mkdir()
    base_ts = 1_700_000_000

    # Create 40 verified run directories.
    for i in range(40):
        d = state.prepare_run_dir(runs_root, f"rel-ok-{i:03d}")
        state.write_run_manifest(d, {"release_id": d.name, "outcome": "verified"})
        (d / "deploy.log").write_text("ok\n", encoding="utf-8")
        os.utime(d, (base_ts + i, base_ts + i))

    # Create 28 incident run directories (mixed rollback / failed / halted).
    incident_outcomes = ("rolled_back", "failed", "halted")
    for i in range(28):
        d = state.prepare_run_dir(runs_root, f"rel-inc-{i:03d}")
        state.write_run_manifest(
            d,
            {"release_id": d.name, "outcome": incident_outcomes[i % len(incident_outcomes)]},
        )
        (d / "rollback.log").write_text("incident\n", encoding="utf-8")
        os.utime(d, (base_ts + 1000 + i, base_ts + 1000 + i))

    res = state.gc_run_dirs(runs_root)
    assert len(res["kept_verified"]) == 30
    assert len(res["kept_incidents"]) == 20
    assert len(res["deleted"]) == 18  # 10 verified + 8 incidents
    assert res["freed_bytes"] > 0

    # Newest 30 verified (010..039) kept; oldest 10 (000..009) removed.
    assert "rel-ok-039" in res["kept_verified"]
    assert "rel-ok-010" in res["kept_verified"]
    assert not (runs_root / "rel-ok-009").exists()

    # Newest 20 incidents (008..027) kept; oldest 8 (000..007) removed.
    assert "rel-inc-027" in res["kept_incidents"]
    assert "rel-inc-008" in res["kept_incidents"]
    assert not (runs_root / "rel-inc-007").exists()


def test_rotate_release_history_jsonl_at_5mib_keeps_latest_2000(tmp_path: Path) -> None:
    history = tmp_path / "release-history.jsonl"

    # Under 5 MiB -> no rotation.
    small_lines = [json.dumps({"seq": i, "pad": "z" * 100}) for i in range(10)]
    history.write_text("\n".join(small_lines) + "\n", encoding="utf-8")
    no_rot = state.rotate_release_history_jsonl(history)
    assert no_rot["rotated"] is False
    assert no_rot["archive_path"] is None

    # Over 5 MiB with 2600 lines (~2.2 KiB each -> ~5.7 MiB) -> rotates to .1 and keeps 2000.
    pad = "p" * 2200
    many_lines = [json.dumps({"seq": i, "pad": pad}) for i in range(2600)]
    history.write_text("\n".join(many_lines) + "\n", encoding="utf-8")
    assert history.stat().st_size > state.HISTORY_ROTATE_BYTES

    rot = state.rotate_release_history_jsonl(history)
    assert rot["rotated"] is True
    assert rot["original_lines"] == 2600
    assert rot["kept_lines"] == 2000
    archive = Path(rot["archive_path"])
    assert archive.name == "release-history.jsonl.1"
    assert archive.is_file()
    assert len(archive.read_text(encoding="utf-8").splitlines()) == 2600

    active_lines = history.read_text(encoding="utf-8").splitlines()
    assert len(active_lines) == 2000
    assert json.loads(active_lines[0])["seq"] == 600
    assert json.loads(active_lines[-1])["seq"] == 2599

    # Idempotency: if the remaining 2000 wide lines STILL exceed max_bytes, re-running
    # without new excess lines MUST skip and NOT overwrite the existing `.1` archive!
    archive_before = archive.read_bytes()
    assert history.stat().st_size > 1_000_000
    second_rot = state.rotate_release_history_jsonl(
        history, max_bytes=1_000_000, keep_lines=2000
    )
    assert second_rot["rotated"] is False
    assert second_rot["reason"] == "no_excess_lines"
    assert archive.read_bytes() == archive_before


def test_gc_rolled_back_dirs_keeps_2_newest_and_preserves_other_files(tmp_path: Path) -> None:
    backups = tmp_path / "backups"
    backups.mkdir()
    (backups / "pre-release-aaa-to-bbb.db").write_bytes(b"backup")
    base_ts = 1_700_000_000
    for i in range(5):
        d = backups / f"rolled-back-rel-{i}"
        d.mkdir()
        (d / "qsuite.db").write_bytes(b"old-db")
        os.utime(d, (base_ts + i, base_ts + i))

    res = state.gc_rolled_back_dirs(backups)
    assert res["kept"] == ["rolled-back-rel-4", "rolled-back-rel-3"]
    assert set(res["deleted"]) == {
        "rolled-back-rel-0",
        "rolled-back-rel-1",
        "rolled-back-rel-2",
    }
    assert (backups / "pre-release-aaa-to-bbb.db").is_file()


def test_current_release_payload_state_machine_atomic_write_and_sanitization(
    tmp_path: Path,
) -> None:
    import pytest
    import stat as stat_mod
    import subprocess

    target_sha = "3af67b33a489" + ("0" * 52)
    from_sha = "a61eca55fc87" + ("1" * 52)
    out_file = tmp_path / "current_release.json"

    # Active stage observing: finished_at must be None, observation validated.
    active = state.build_current_release_payload(
        stage="observing",
        action="deploy",
        release_id="rel-80",
        target_sha=target_sha,
        from_sha=from_sha,
        started_at="2026-12-27T06:30:00Z",
        observation={"round": 6, "total_rounds": 12, "last_verdict": "healthy"},
    )
    written = state.write_current_release(out_file, active)
    assert written["stage"] == "observing"
    assert written["finished_at"] is None
    assert written["target_short"] == "3af67b33a489"
    assert written["from_short"] == "a61eca55fc87"
    assert written["target_build_id"] == "3af67b33a489-linux-x86_64"
    assert (out_file.stat().st_mode & 0o777) == 0o644

    # Terminal stage halted: finished_at set and absolute paths stripped from summary.
    halted = state.build_current_release_payload(
        stage="halted",
        action="rollback",
        release_id="rel-80",
        target_sha=from_sha,
        from_sha=target_sha,
        started_at="2026-12-27T06:30:00Z",
        summary="backup missing at /data/qsuite/backups/pre-release-a-to-b.db",
    )
    assert halted["finished_at"] is not None
    assert "/data/qsuite" not in (halted["summary"] or "")
    assert "<path>" in (halted["summary"] or "")

    # Invalid stage / verdict / SHA rejected.
    with pytest.raises(ValueError):
        state.build_current_release_payload(stage="unknown_stage")
    with pytest.raises(ValueError):
        state.build_current_release_payload(
            stage="observing",
            observation={"round": 1, "total_rounds": 3, "last_verdict": "bogus"},
        )
    with pytest.raises(ValueError):
        state.build_current_release_payload(stage="preflight", target_sha="not-a-sha!")

    # Refuses to overwrite symlink target.
    real_file = tmp_path / "real.json"
    real_file.write_text("{}", encoding="utf-8")
    link_file = tmp_path / "link.json"
    link_file.symlink_to(real_file)
    with pytest.raises(ValueError, match="symlink"):
        state.write_current_release(link_file, active)

    # Remote update helper is non-fatal on SSH failure.
    def failing_ssh(cmd, **kwargs):
        return subprocess.CompletedProcess(cmd, 255, stdout="", stderr="connection refused")

    ok, err = state.update_remote_current_release(
        host="qsuite-prod",
        compose_dir="/data/qsuite",
        payload=active,
        ssh_runner=failing_ssh,
    )
    assert ok is False
    assert err is not None and "connection refused" in err

    # CLI update-release --file works end to end.
    rc = state.main(
        [
            "update-release",
            "--file",
            str(out_file),
            "--stage",
            "succeeded",
            "--release-id",
            "rel-80",
            "--target-sha",
            target_sha,
            "--from-sha",
            from_sha,
            "--started-at",
            "2026-12-27T06:30:00Z",
        ]
    )
    assert rc == 0
    doc = json.loads(out_file.read_text(encoding="utf-8"))
    assert doc["stage"] == "succeeded"
    assert doc["finished_at"] is not None
    assert stat_mod.S_ISREG(out_file.stat().st_mode)


def test_current_release_redacts_secrets_and_validates_identifiers() -> None:
    payload = state.build_current_release_payload(
        stage="halted",
        release_id="rel-sec-1",
        target_sha="a" * 64,
        target_build_id="aaaaaaaaaaaa-linux-x86_64",
        from_sha="b" * 64,
        summary=(
            '6/12 [/data/qsuite/b(FAKE).db] (/data/qsuite/db(1)/qsuite.db?mode=ro:42) '
            'Authorization: Bearer auth_tok_1 authorization=Basic dXNlcjpwYXNz '
            'db_password: "my secret!" secret_key=s_key_1 token=tok_123 '
            'file:///data/qsuite/x.db "/root/.ssh/my dir/id_ed25519" '
            "'/var/log/app.log' C:\\Users\\admin\\k.pem"
        ),
    )
    summary = payload["summary"]
    assert summary is not None
    for leaked in (
        "auth_tok_1",
        "dXNlcjpwYXNz",
        "my secret!",
        "s_key_1",
        "tok_123",
        "/data/qsuite",
        "FAKE",
        "db(1)",
        "mode=ro",
        "/root/.ssh",
        "/var/log",
        "C:\\Users",
    ):
        assert leaked not in summary
    assert "6/12" in summary
    assert "[<path>]" in summary
    assert "(<path>)" in summary
    assert "[REDACTED]" in summary
    assert "<path>" in summary

    with pytest.raises(ValueError, match="release_id"):
        state.build_current_release_payload(
            stage="preflight", release_id="rel; password=abc"
        )
    with pytest.raises(ValueError, match="release_id"):
        state.build_current_release_payload(
            stage="preflight", release_id="rel-authorization-1"
        )
    with pytest.raises(ValueError, match="target_build_id"):
        state.build_current_release_payload(
            stage="preflight",
            release_id="rel-ok",
            target_build_id="bad/path/secret=1",
        )
    for bad_ts in (
        "password=leaked",
        "2026-12-27T06:30:00+08:60",
        "2026-12-27T06:30:00-00:99",
        "2026-12-27T06:30:00+24:00",
    ):
        with pytest.raises(ValueError, match="started_at"):
            state.build_current_release_payload(
                stage="preflight",
                release_id="rel-ok",
                started_at=bad_ts,
            )
    with pytest.raises(ValueError, match="updated_at"):
        state.build_current_release_payload(
            stage="preflight",
            release_id="rel-ok",
            updated_at="2026-12-27T06:30:00+08:60",
        )
    with pytest.raises(ValueError, match="finished_at"):
        state.build_current_release_payload(
            stage="halted",
            release_id="rel-ok",
            finished_at="2026-12-27T06:30:00-00:99",
        )


def test_current_release_redacts_unquoted_spaced_paths_preserving_progress_text() -> None:
    cases = [
        (
            "failed reading /data/my dir/FAKE.db；继续下一轮",
            "failed reading <path>；继续下一轮",
            ("FAKE.db", "my dir"),
        ),
        (
            "open file:///data/my dir/sub folder/FAKE.db 进度 6/12",
            "open <path> 进度 6/12",
            ("FAKE.db", "sub folder"),
        ),
        (
            r"load C:\Program Files\FAKE\db.sqlite 正在回滚",
            "load <path> 正在回滚",
            ("Program", "Files", "FAKE", "db.sqlite"),
        ),
        (
            "load D:/My Data/sub dir/FAKE(1).db: access denied",
            "load <path>: access denied",
            ("My Data", "FAKE"),
        ),
        (
            "read ~/my dir/my file.db (round 2/12)",
            "read <path> (round 2/12)",
            ("my dir", "my file.db"),
        ),
        (
            "backup /data/my dir/FAKE.db and ~/other dir/FAKE2.db, next step",
            "backup <path> and <path>, next step",
            ("FAKE.db", "FAKE2.db", "my dir", "other dir"),
        ),
    ]
    for raw_summary, expected, forbidden in cases:
        payload = state.build_current_release_payload(
            stage="halted",
            release_id="rel-sp-1",
            summary=raw_summary,
        )
        assert payload["summary"] == expected
        for tok in forbidden:
            assert tok not in payload["summary"]


def test_current_release_shared_path_redaction_vectors() -> None:
    repo_root = Path(__file__).resolve().parents[3]
    fixture_path = repo_root / "scripts" / "testdata" / "path_redaction_cases.json"
    cases = json.loads(fixture_path.read_text(encoding="utf-8"))
    assert len(cases) >= 80
    for case in cases:
        payload = state.build_current_release_payload(
            stage="halted",
            release_id="rel-vec-1",
            summary=case["input"],
        )
        out = payload["summary"]
        assert out == case["expected"], f"[{case['id']}] input={case['input']!r} got={out!r}"
        for tok in case.get("forbidden", []):
            assert tok not in out, f"[{case['id']}] leaked {tok!r} in {out!r}"
