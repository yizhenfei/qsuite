"""No remote mutations, including progress writes, after an unresolved target."""

import json
import subprocess
import sys
from pathlib import Path

import pytest

AGENT_DIR = Path(__file__).resolve().parent.parent
if str(AGENT_DIR) not in sys.path:
    sys.path.insert(0, str(AGENT_DIR))

import rollback  # noqa: E402


@pytest.mark.parametrize("migration", [True, False])
@pytest.mark.parametrize("pin", ["", "abc", None])
def test_missing_or_invalid_preflight_identity_stops_both_paths(tmp_path, migration, pin):
    calls = []

    def read_only(cmd, **kwargs):
        calls.append(cmd)
        assert cmd[0] == "ssh" and cmd[-1].startswith("python3 - ")
        assert "deployment_pin(real_compose)" in kwargs["input"]
        return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps({"target_pin": pin}), stderr="")

    result = rollback.rollback_release(
        host="fixture", compose_dir=str(tmp_path), prev_short="a" * 12, target_short="b" * 12,
        has_migration=migration, update_remote_progress=True, repo_root=tmp_path, runner=read_only,
    )
    assert result["status"] == "halted" and result["halted_at_step"] == 1
    assert "PRE_STOP_HALTED" in result["reason"]
    assert not result["stopped_service"] and len(calls) == 1
    assert not list(tmp_path.iterdir())
