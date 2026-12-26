from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

AGENT_DIR = Path(__file__).resolve().parent.parent
if str(AGENT_DIR) not in sys.path:
    sys.path.insert(0, str(AGENT_DIR))

import path_classifier as pc  # noqa: E402


def test_non_runtime_whitelist_skips_deploy_and_cli() -> None:
    files = [
        "docs/design/auto-release-and-cli-distribution.md",
        "README.md",
        "nested/NOTES.md",
        "LICENSE",
        ".github/workflows/ci.yml",
        ".agents/skills/qsuite-pr-land/SKILL.md",
        ".githooks/pre-commit",
        "tools/jq_reconcile/test_reconcile.py",
        "reconcile/strategies/src/lib.rs",
        "examples/etf-momentum/src/lib.rs",
        "ops/release-agent/observer.py",
        "ruff.toml",
        ".cargo/mutants.toml",
        "scripts/check-invariants.py",
        "scripts/test_deploy_guards.py",
        "scripts/qa-check.sh",
        "scripts/classify-ci-changes.py",
        "scripts/init-dev-home.sh",
        "scripts/install-hooks.sh",
        "scripts/deploy-local.sh",
    ]
    res = pc.classify_paths(files)
    assert res["server_runtime"] is False
    assert res["cli_binary"] is False
    assert res["route"] == "skip"
    assert res["server_runtime_files"] == []
    assert res["cli_binary_files"] == []
    assert res["total_files"] == len(files)


def test_cli_only_route_for_bins_qsuite() -> None:
    res = pc.classify_paths(
        ["bins/qsuite/src/main.rs", "bins/qsuite/build.rs", "docs/design/release-model.md"]
    )
    assert res["server_runtime"] is False
    assert res["cli_binary"] is True
    assert res["route"] == "cli_only"
    assert res["cli_binary_files"] == ["bins/qsuite/src/main.rs", "bins/qsuite/build.rs"]


def test_cargo_manifest_and_lock_trigger_both_server_and_cli() -> None:
    for path in ("Cargo.toml", "Cargo.lock"):
        res = pc.classify_paths([path])
        assert res["server_runtime"] is True
        assert res["cli_binary"] is True
        assert res["route"] == "full_release"
        assert res["server_runtime_files"] == [path]
        assert res["cli_binary_files"] == [path]


def test_server_runtime_fail_safe_for_runtime_and_unknown_files() -> None:
    runtime_paths = [
        "crates/qsuite-jobs/src/lib.rs",
        "bins/qsuited/src/http.rs",
        "web/src/App.tsx",
        "Dockerfile",
        "deploy/docker-compose.master.yml",
        "scripts/deploy-prod.sh",
        "scripts/deploy_prod_helper.py",
        "scripts/nested/check-foo.py",
        "brand_new_top_level_file.txt",
    ]
    for path in runtime_paths:
        res = pc.classify_paths([path])
        assert res["server_runtime"] is True, f"expected server_runtime=True for {path}"
        assert res["cli_binary"] is False
        assert res["route"] == "full_release"


def test_cli_with_files_and_real_git_repo(tmp_path: Path, capsys) -> None:
    # 1. --files mode
    rc = pc.main(["--files", "./bins/qsuite/src/main.rs", "--json"])
    assert rc == 0
    out = json.loads(capsys.readouterr().out)
    assert out["route"] == "cli_only"
    assert out["cli_binary"] is True
    assert out["server_runtime"] is False

    # 2. --repo --base --target mode against real temporary git repo
    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run(["git", "init"], cwd=repo, check=True, capture_output=True)
    subprocess.run(
        ["git", "config", "user.email", "test@example.com"], cwd=repo, check=True
    )
    subprocess.run(["git", "config", "user.name", "Test"], cwd=repo, check=True)
    (repo / "README.md").write_text("v1\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=repo, check=True)
    subprocess.run(["git", "commit", "-m", "init"], cwd=repo, check=True, capture_output=True)
    base_sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=repo, check=True, capture_output=True, text=True
    ).stdout.strip()

    (repo / "crates" / "qsuite-core").mkdir(parents=True)
    (repo / "crates" / "qsuite-core" / "lib.rs").write_text("// change\n", encoding="utf-8")
    (repo / "bins" / "qsuite").mkdir(parents=True)
    (repo / "bins" / "qsuite" / "main.rs").write_text("// cli\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=repo, check=True)
    subprocess.run(["git", "commit", "-m", "feat"], cwd=repo, check=True, capture_output=True)
    target_sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=repo, check=True, capture_output=True, text=True
    ).stdout.strip()

    rc2 = pc.main(
        ["--repo", str(repo), "--base", base_sha, "--target", target_sha, "--json"]
    )
    assert rc2 == 0
    out2 = json.loads(capsys.readouterr().out)
    assert out2["server_runtime"] is True
    assert out2["cli_binary"] is True
    assert out2["route"] == "full_release"

    # 3. Invalid SHA fails closed with non-zero exit
    rc3 = pc.main(
        ["--repo", str(repo), "--base", "deadbeefdeadbeef", "--target", target_sha, "--json"]
    )
    assert rc3 == 1


def test_git_diff_no_renames_and_non_ascii_paths(tmp_path: Path) -> None:
    repo = tmp_path / "repo-mv"
    repo.mkdir()
    subprocess.run(["git", "init"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=repo, check=True)
    subprocess.run(["git", "config", "user.name", "Test"], cwd=repo, check=True)

    (repo / "crates" / "qsuite-core").mkdir(parents=True)
    (repo / "crates" / "qsuite-core" / "mod.rs").write_text("pub fn x() {}\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=repo, check=True)
    subprocess.run(["git", "commit", "-m", "c1"], cwd=repo, check=True, capture_output=True)
    sha1 = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=repo, check=True, capture_output=True, text=True
    ).stdout.strip()

    # 1. Pure rename from runtime crate into docs/ MUST still trigger server_runtime=True!
    (repo / "docs").mkdir()
    subprocess.run(
        ["git", "mv", "crates/qsuite-core/mod.rs", "docs/mod.rs"], cwd=repo, check=True
    )
    subprocess.run(["git", "commit", "-m", "mv-to-docs"], cwd=repo, check=True, capture_output=True)
    sha2 = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=repo, check=True, capture_output=True, text=True
    ).stdout.strip()

    mv_files = pc.git_diff_files(repo, sha1, sha2)
    assert "crates/qsuite-core/mod.rs" in mv_files
    mv_res = pc.classify_paths(mv_files)
    assert mv_res["server_runtime"] is True
    assert mv_res["route"] == "full_release"

    # 2. Chinese filename inside bins/qsuite/ MUST NOT be octal-quoted!
    (repo / "bins" / "qsuite").mkdir(parents=True)
    (repo / "bins" / "qsuite" / "中文测试.rs").write_text("// cn\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=repo, check=True)
    subprocess.run(["git", "commit", "-m", "cn-cli"], cwd=repo, check=True, capture_output=True)
    sha3 = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=repo, check=True, capture_output=True, text=True
    ).stdout.strip()

    cn_files = pc.git_diff_files(repo, sha2, sha3)
    assert cn_files == ["bins/qsuite/中文测试.rs"]
    cn_res = pc.classify_paths(cn_files)
    assert cn_res["server_runtime"] is False
    assert cn_res["cli_binary"] is True
    assert cn_res["route"] == "cli_only"
