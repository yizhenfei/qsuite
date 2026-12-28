"""The backup reserve must preserve the existing release-agent stop boundary."""

import json
import subprocess
from pathlib import Path

import pytest
from test_rollback import (
    SHA_B,
    SHA_C,
    _preflight_payload,
    _step2_ok_payload,
    _step3_ok_payload,
    rollback,
)


@pytest.mark.parametrize("live,backup", [(4097, 4096), (4096, 4097)])
@pytest.mark.parametrize("free", [6145, 6146, 6147])
def test_pre_stop_free_bytes_boundary(tmp_path: Path, live: int, backup: int, free: int) -> None:
    stop_requested = []

    def runner(cmd, **kwargs):
        assert cmd[0] == "ssh"
        remote = cmd[-1]
        if "--step3-disk-check" in remote:
            out = _step3_ok_payload(size=backup, live=live, free=free)
        elif remote.startswith("python3 - "):
            out = json.dumps(_preflight_payload(backup_size=backup))
        elif ":/backups:ro" in remote:
            out = _step2_ok_payload(size=backup)
        elif "docker compose -f docker-compose.yml stop qsuited" in remote:
            stop_requested.append(True)
            return subprocess.CompletedProcess(cmd, 1, stdout="", stderr="simulation stopped before cutover")
        else:
            raise AssertionError(cmd)
        return subprocess.CompletedProcess(cmd, 0, stdout=out, stderr="")

    result = rollback.rollback_release(
        prev_short=SHA_B[:12],
        target_short=SHA_C[:12],
        has_migration=True,
        repo_root=tmp_path,
        runner=runner,
    )
    assert result["stopped_service"] is False
    assert stop_requested == ([True] if free >= 6146 else [])
    check = next(step for step in result["steps"] if step["name"] == "check_disk_space")
    assert check["ok"] is (free >= 6146)
    assert check.get("detail", check)["required_bytes"] == 6146
