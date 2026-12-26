from __future__ import annotations

import json
import os
import stat
import subprocess
import sys
from pathlib import Path

import pytest

AGENT_DIR = Path(__file__).resolve().parent.parent
if str(AGENT_DIR) not in sys.path:
    sys.path.insert(0, str(AGENT_DIR))

import install_cli  # noqa: E402


def _write_fake_qsuite(path: Path, short_sha: str, git_sha: str | None = None, exit_code: int = 0) -> None:
    full_sha = git_sha or (short_sha + "0" * 52)
    payload = json.dumps(
        {
            "version": "0.1.0",
            "git_sha": full_sha,
            "short_sha": short_sha,
            "build_id": f"{short_sha}-linux-x86_64",
            "target": "linux-x86_64",
        }
    )
    script = f"#!/usr/bin/env sh\nprintf '%s\\n' '{payload}'\nexit {exit_code}\n"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(script, encoding="utf-8")
    os.chmod(path, 0o755)


def _setup_git_origin_and_clone(tmp_path: Path) -> tuple[Path, str, str]:
    origin = tmp_path / "origin.git"
    subprocess.run(["git", "init", "--bare", str(origin)], check=True, capture_output=True)

    dev = tmp_path / "dev-repo"
    subprocess.run(["git", "clone", str(origin), str(dev)], check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "dev@example.com"], cwd=dev, check=True)
    subprocess.run(["git", "config", "user.name", "Dev"], cwd=dev, check=True)
    subprocess.run(["git", "checkout", "-b", "main"], cwd=dev, check=True, capture_output=True)

    (dev / "README.md").write_text("v1\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=dev, check=True)
    subprocess.run(["git", "commit", "-m", "c1"], cwd=dev, check=True, capture_output=True)
    c1 = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=dev, check=True, capture_output=True, text=True
    ).stdout.strip()

    (dev / "README.md").write_text("v2\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=dev, check=True)
    subprocess.run(["git", "commit", "-m", "c2"], cwd=dev, check=True, capture_output=True)
    c2 = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=dev, check=True, capture_output=True, text=True
    ).stdout.strip()
    subprocess.run(["git", "push", "-u", "origin", "main"], cwd=dev, check=True, capture_output=True)

    # Switch developer repo to a dirty feature branch to verify installer never touches it.
    subprocess.run(["git", "checkout", "-b", "feat/wip", c1], cwd=dev, check=True, capture_output=True)
    (dev / "wip.txt").write_text("dirty uncommitted work\n", encoding="utf-8")
    return dev, c1, c2


def test_install_cli_idempotent_up_to_date_skips_build(tmp_path: Path) -> None:
    commit = "abcdef012345" + "9" * 52
    target_bin = tmp_path / "bin" / "qsuite"
    _write_fake_qsuite(target_bin, commit[:12], git_sha=commit)

    called: list[list[str]] = []

    def fail_if_called(cmd, **kwargs):
        called.append(cmd)
        raise AssertionError(f"should not invoke external command: {cmd}")

    res = install_cli.install_cli(
        repo=tmp_path / "unused-repo",
        worktree=tmp_path / "wt",
        commit=commit,
        target_bin=target_bin,
        runner=fail_if_called,
        which_fn=lambda name: str(target_bin) if name == "qsuite" else None,
    )
    assert res["status"] == "up_to_date"
    assert res["short_sha"] == commit[:12]
    assert res["path_shadow_warning"] is None
    assert called == []
    assert Path(f"{tmp_path / 'wt'}.lock").is_file()


def test_install_cli_atomic_replace_and_detached_worktree(tmp_path: Path) -> None:
    dev_repo, c1, c2 = _setup_git_origin_and_clone(tmp_path)
    worktree = tmp_path / "cli-worktree"
    target_bin = tmp_path / "bin" / "qsuite"
    _write_fake_qsuite(target_bin, c1[:12], git_sha=c1)

    cargo_envs: list[dict[str, str]] = []

    def runner(cmd, **kwargs):
        if cmd[0] == "cargo":
            env = kwargs.get("env") or {}
            cargo_envs.append(dict(env))
            target_dir = Path(env["CARGO_TARGET_DIR"])
            built = target_dir / "release" / "qsuite"
            _write_fake_qsuite(built, env["QSUITE_GIT_SHA"][:12], git_sha=env["QSUITE_GIT_SHA"])
            return subprocess.CompletedProcess(cmd, 0, stdout="built\n", stderr="")
        return subprocess.run(cmd, **kwargs)

    res = install_cli.install_cli(
        repo=dev_repo,
        worktree=worktree,
        commit=c2,
        target_bin=target_bin,
        runner=runner,
        which_fn=lambda name: str(target_bin) if name == "qsuite" else None,
    )
    assert res["status"] == "installed"
    assert res["short_sha"] == c2[:12]
    assert res["installed_version"]["short_sha"] == c2[:12]
    assert res["path_shadow_warning"] is None
    assert len(cargo_envs) == 1
    assert cargo_envs[0]["QSUITE_GIT_SHA"] == c2
    assert "QSUITE_BUILD_ID" not in cargo_envs[0]

    # Target binary is executable (0755) and reports c2; no temp files left behind.
    assert (os.stat(target_bin).st_mode & 0o777) == 0o755
    assert list(target_bin.parent.glob(".qsuite.new.*")) == []
    probed = install_cli.probe_binary_version(target_bin)
    assert probed is not None and probed["short_sha"] == c2[:12]

    # Developer repo branch and dirty file were never touched.
    dev_branch = subprocess.run(
        ["git", "rev-parse", "--abbrev-ref", "HEAD"],
        cwd=dev_repo,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    assert dev_branch == "feat/wip"
    assert (dev_repo / "wip.txt").read_text(encoding="utf-8") == "dirty uncommitted work\n"

    # Worktree is detached at c2.
    wt_head = subprocess.run(
        ["git", "rev-parse", "HEAD"],
        cwd=worktree,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    assert wt_head == c2


def test_install_cli_smoke_failure_preserves_old_binary(tmp_path: Path) -> None:
    dev_repo, c1, c2 = _setup_git_origin_and_clone(tmp_path)
    worktree = tmp_path / "cli-worktree"
    target_bin = tmp_path / "bin" / "qsuite"
    _write_fake_qsuite(target_bin, c1[:12], git_sha=c1)
    old_bytes = target_bin.read_bytes()

    def bad_cargo_runner(cmd, **kwargs):
        if cmd[0] == "cargo":
            env = kwargs.get("env") or {}
            built = Path(env["CARGO_TARGET_DIR"]) / "release" / "qsuite"
            # Built binary reports wrong short_sha!
            _write_fake_qsuite(built, "ffffffffffff")
            return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")
        return subprocess.run(cmd, **kwargs)

    with pytest.raises(RuntimeError, match="short_sha mismatch"):
        install_cli.install_cli(
            repo=dev_repo,
            worktree=worktree,
            commit=c2,
            target_bin=target_bin,
            runner=bad_cargo_runner,
            which_fn=lambda _: str(target_bin),
        )

    # Old binary completely untouched and temp file cleaned up.
    assert target_bin.read_bytes() == old_bytes
    assert list(target_bin.parent.glob(".qsuite.new.*")) == []
    assert stat.S_IMODE(os.stat(target_bin).st_mode) == 0o755


def test_install_cli_detects_path_shadowing(tmp_path: Path) -> None:
    commit = "1234567890ab" + "0" * 52
    target_bin = tmp_path / "local" / "qsuite"
    shadow_bin = tmp_path / "cargo" / "qsuite"
    _write_fake_qsuite(target_bin, commit[:12], git_sha=commit)
    _write_fake_qsuite(shadow_bin, "000000000000")

    res = install_cli.install_cli(
        repo=tmp_path / "repo",
        worktree=tmp_path / "wt",
        commit=commit,
        target_bin=target_bin,
        which_fn=lambda name: str(shadow_bin) if name == "qsuite" else None,
    )
    assert res["status"] == "up_to_date"
    assert res["path_shadow_warning"] is not None
    assert "PATH shadow detected" in res["path_shadow_warning"]
    assert str(shadow_bin) in res["path_shadow_warning"]


def test_install_cli_refuses_main_repo_and_unmanaged_or_active_branch_worktrees(
    tmp_path: Path,
) -> None:
    dev_repo, c1, c2 = _setup_git_origin_and_clone(tmp_path)
    target_bin = tmp_path / "bin" / "qsuite"
    _write_fake_qsuite(target_bin, c1[:12], git_sha=c1)

    # 1. Passing main repo as --worktree MUST be rejected immediately.
    with pytest.raises(RuntimeError, match="main repository"):
        install_cli.install_cli(
            repo=dev_repo,
            worktree=dev_repo,
            commit=c2,
            target_bin=target_bin,
        )

    # 2. Passing an existing linked worktree WITHOUT marker MUST be rejected.
    unmanaged_wt = tmp_path / "active-dev-wt"
    subprocess.run(
        ["git", "-C", str(dev_repo), "worktree", "add", "-b", "feat/dev-active", str(unmanaged_wt), c1],
        check=True,
        capture_output=True,
    )
    with pytest.raises(RuntimeError, match="unmanaged worktree"):
        install_cli.install_cli(
            repo=dev_repo,
            worktree=unmanaged_wt,
            commit=c2,
            target_bin=target_bin,
        )

    # 3. Even if marker file exists, a worktree on an active named branch MUST be rejected!
    (unmanaged_wt / install_cli.MANAGED_WORKTREE_MARKER).write_text("{}\n", encoding="utf-8")
    with pytest.raises(RuntimeError, match="active branch"):
        install_cli.install_cli(
            repo=dev_repo,
            worktree=unmanaged_wt,
            commit=c2,
            target_bin=target_bin,
        )

    # Verify active developer worktree stayed on feat/dev-active and was NOT detached!
    branch = subprocess.run(
        ["git", "-C", str(unmanaged_wt), "rev-parse", "--abbrev-ref", "HEAD"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    assert branch == "feat/dev-active"
