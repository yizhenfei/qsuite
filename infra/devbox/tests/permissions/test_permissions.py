"""Offline role boundary and evidence fixtures, without credentials or host commands."""

import ast
import errno
import importlib
import io
import json
import multiprocessing as mp
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest.mock import patch

LIB = Path(__file__).resolve().parents[2] / "permissions"
sys.path.insert(0, str(LIB))
THREADS = {
    role: f"00000000-0000-4000-8000-{index:012d}"
    for index, role in enumerate(
        ("rd", "rd2", "rd3", "rd4", "qa", "sre", "release", "alerts"), 1
    )
}
CONFIG = {
    "home": "/fixture/home",
    "project": "/fixture/project",
    "repo": "fixture/project",
    "gh": "/usr/bin/gh",
    "reconcile_env": "/fixture/env",
    "proxy": "",
    "user": "fixture",
    "uid": 1000,
    "threads": THREADS,
}
fixture = types.ModuleType("settings")
fixture.CONFIG = CONFIG
fixture.SCRIPT_ROOT = Path("/fixture/scripts")
fixture.PINS = {}
real_settings_src = (LIB / "settings.py").read_text().split("CONFIG = ")[0]
settings_helpers = {"__file__": str(LIB / "settings.py")}
exec(compile(real_settings_src, str(LIB / "settings.py"), "exec"), settings_helpers)
fixture.rd_roles = settings_helpers["rd_roles"]
fixture.validate_threads = settings_helpers["validate_threads"]
with patch.dict(sys.modules, settings=fixture):
    ops = importlib.import_module("ops")
    rd = importlib.import_module("rd")
    issues = importlib.import_module("issues")
    builds = importlib.import_module("build_ops")
    scope = importlib.import_module("qa_scope")


def claim_worker(state, tid, gate, entered, release):
    work = state / tid
    work.mkdir()

    def held(_):
        entered.set()
        if not release.wait(10):
            raise RuntimeError("claim fixture timed out")
        return 0

    with (
        patch.multiple(rd, STATE=state, RD=tid, WORK=work, ACTIVE=work / "owned.json"),
        patch.object(rd, "peer_issues", return_value=set()),
        patch.object(rd, "claim_under_lock", side_effect=held),
    ):
        gate.wait(10)
        raise SystemExit(rd.claim("1"))


class Boundaries(unittest.TestCase):
    def test_qa_queue_and_baseline_review_are_separate(self):
        with (
            patch.object(issues, "pinned"),
            patch.object(issues, "git_config"),
            patch.object(issues, "run") as runner,
        ):
            for tail, role in (([], "qa"), (["review"], "review")):
                issues.handle("qa", "queue", tail)
                runner.assert_called_with(
                    [*issues.FLOW, "queue", "--role", role, "--json"]
                )
            with self.assertRaises(ops.Denied):
                issues.handle("qa", "queue", ["rd"])

    def test_bindings(self):
        for role in ("rd", "rd2", "rd3", "rd4", "qa", "sre"):
            self.assertEqual(ops.role_for(THREADS[role]), role)
        for tid in ("", "garbage", THREADS["release"], THREADS["alerts"]):
            with self.assertRaises((ValueError, ops.Denied)):
                ops.role_for(tid)

    def test_settings_validate_dynamic_rd(self):
        valid_4 = dict(THREADS)
        fixture.validate_threads(valid_4)
        self.assertEqual(fixture.rd_roles(valid_4), ("rd", "rd2", "rd3", "rd4"))
        non_contig = {k: v for k, v in THREADS.items() if k != "rd2"}
        with self.assertRaises(ValueError):
            fixture.validate_threads(non_contig)
        out_of_range = THREADS | {"rd9": "00000000-0000-4000-8000-000000000099"}
        with self.assertRaises(ValueError):
            fixture.validate_threads(out_of_range)

    def test_rd_reports_and_peer_exclusion_scale(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            for role in ("rd3", "rd4"):
                report_dir = root / ".dev-home/reports" / role
                report_dir.mkdir(parents=True)
                (report_dir / "note.md").write_text(f"from {role}")
                with patch.multiple(issues, ROOT=root, RD=THREADS[role]):
                    self.assertEqual(issues.report("note.md"), f"from {role}")
            state = root / "state"
            (state / THREADS["rd3"]).mkdir(parents=True)
            (state / THREADS["rd3"] / "owned.json").write_text(
                json.dumps({"number": "42", "claimed": True})
            )
            (state / THREADS["rd4"]).mkdir(parents=True)
            (state / THREADS["rd4"] / "tree-rd77").write_bytes(b"gitdir: x")
            tree77 = root / ".dev-home/ops-trees" / THREADS["rd4"] / "rd77"
            tree77.mkdir(parents=True)
            (tree77 / ".git").write_bytes(b"gitdir: x")
            with patch.multiple(rd, ROOT=root, STATE=state, RD=THREADS["rd"]):
                self.assertEqual(rd.peer_issues(), {"42", "77"})

    def test_scope(self):
        for role, forbidden in {
            "rd": ["verify-pass", "deploy", "sre-create", "qa-claim"],
            "rd2": ["verify-pass", "approve-design"],
            "qa": ["rd-commit", "deploy", "sre-create"],
            "sre": ["test", "verify-pass", "rd-claim"],
        }.items():
            for op in forbidden:
                self.assertNotIn(op, ops.PERM[role])
        self.assertEqual(ops.PERM["rd"], ops.PERM["rd2"])
        self.assertEqual(ops.PERM["rd"], ops.PERM["rd3"])
        self.assertEqual(ops.PERM["rd"], ops.PERM["rd4"])
        self.assertNotIn("isolation", ops.DEV)

    def test_claims_and_cache_separated(self):
        with (
            tempfile.TemporaryDirectory() as tmp,
            patch.object(builds, "ROOT", Path(tmp).resolve()),
        ):
            paths = [builds.tree_path(tid, "task") for tid in THREADS.values()]
            self.assertEqual(len(set(paths)), len(paths))
            self.assertIn(
                'private(STATE / "rd-claim-locks")', (LIB / "rd.py").read_text()
            )

    def test_heartbeat_requires_exact_role(self):
        with (
            tempfile.TemporaryDirectory() as tmp,
            patch.object(ops, "HOME", Path(tmp).resolve()),
        ):
            job = Path(tmp).resolve() / ".local/state/heartbeat/jobs/rd2.json"
            job.parent.mkdir(parents=True)
            data = {
                "thread": THREADS["rd2"],
                "project": str(ops.ROOT),
                "enabled": True,
                "pending": {"marker": "[heartbeat rd2 fixture]"},
            }
            job.write_text(json.dumps(data))
            ops.running("rd2", THREADS["rd2"])
            for change in (
                {"enabled": False},
                {"thread": THREADS["rd"]},
                {"pending": {"marker": "[heartbeat rd fixture]"}},
            ):
                job.write_text(json.dumps(data | change))
                with self.assertRaises(ops.Denied):
                    ops.running("rd2", THREADS["rd2"])

    def test_forked_claim_collision(self):
        with tempfile.TemporaryDirectory() as tmp:
            ctx = mp.get_context("fork")
            gate, entered, release = ctx.Barrier(2), ctx.Event(), ctx.Event()
            children = [
                ctx.Process(
                    target=claim_worker,
                    args=(Path(tmp).resolve(), THREADS[role], gate, entered, release),
                )
                for role in ("rd", "rd2")
            ]
            for child in children:
                child.start()
            try:
                self.assertTrue(entered.wait(10))
                # One process must return busy while the winner still holds the lock.
                for child in children:
                    child.join(0.3)
                self.assertIn(3, [child.exitcode for child in children])
            finally:
                release.set()
                for child in children:
                    child.join(10)
                    if child.is_alive():
                        child.terminate()
                        child.join()
            self.assertEqual(sorted(child.exitcode for child in children), [0, 3])

    def test_report_traversal(self):
        for name in ("../secret.md", "/secret.md", "-x.md"):
            with self.assertRaises(ops.Denied):
                issues.report(name)

    def test_pin_drift(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            (root / "scripts").mkdir()
            (root / "scripts/x.py").write_text("drift")
            with (
                patch.multiple(
                    ops, ROOT=root, SCRIPT_ROOT=root / "scripts", PIN={"x.py": "0" * 64}
                ),
                self.assertRaises(ops.Denied),
            ):
                ops.pinned(["x.py"])

    def test_secure_read_symlink(self):
        with tempfile.TemporaryDirectory() as tmp:
            file = Path(tmp).resolve() / "file"
            file.write_text("fixture")
            link = Path(tmp).resolve() / "link"
            link.symlink_to(file)
            with self.assertRaises(ops.Denied):
                ops.secure_read(link)

    def test_qa_receipt_requires_test_after_lease(self):
        with tempfile.TemporaryDirectory() as tmp:
            tree = Path(tmp).resolve()
            lease = tree / "lease"
            lease.write_text("fixture")
            proof = json.dumps(
                {
                    "sha": "a" * 64,
                    "tree": tree.stat().st_ino,
                    "started": lease.stat().st_mtime_ns - 1,
                }
            ).encode()
            with (
                patch.object(scope, "isolated", return_value=tree),
                patch.object(scope, "head", return_value="a" * 64),
                patch.object(scope, "receipt", return_value=tree / "receipt"),
                patch.object(scope, "secure_read", return_value=proof),
            ):
                with self.assertRaises(ops.Denied):
                    scope.verified("qa", "a" * 64, lease)
                self.assertEqual(scope.verified("qa", "a" * 64), tree)

    def test_failed_tests_remove_receipt(self):
        with tempfile.TemporaryDirectory() as tmp:
            tree = Path(tmp).resolve()
            receipt = tree / "proof"
            receipt.write_text("stale")
            with (
                patch.object(scope, "isolated", return_value=tree),
                patch.object(scope, "head", return_value="a" * 64),
                patch.object(scope, "receipt", return_value=receipt),
            ):
                self.assertEqual(scope.run_verified_test("qa", lambda: 1), 1)
                self.assertFalse(receipt.exists())

    def test_release_ops_permissions_rules_and_actions(self):
        dev_ops = ("build-release", "reconcile-release", "check-pkg", "test-pkg")
        rules = (LIB / "common.rules").read_text()
        watch_tree = ast.parse(
            (LIB.parent / "heartbeat/approval_watch.py").read_text()
        )
        actions = None
        for node in watch_tree.body:
            if (
                isinstance(node, ast.Assign)
                and len(node.targets) == 1
                and isinstance(node.targets[0], ast.Name)
                and node.targets[0].id == "ACTIONS"
            ):
                actions = set(ast.literal_eval(node.value.args[0]))
                break
        self.assertIsNotNone(actions)
        for op in dev_ops:
            for role in ("rd", "rd2", "rd3", "rd4", "qa"):
                self.assertIn(op, ops.PERM[role])
            self.assertNotIn(op, ops.PERM["sre"])
            self.assertIn(f'"{op}"', rules)
            self.assertIn(op, actions)
        self.assertIn('"verify-backup"', rules)

    def test_develop_dispatches_build_release_and_reconcile_release(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp).resolve()
            home = base / "home"
            state = base / "state"
            tree = base / "tree"
            (home / ".cargo/registry").mkdir(parents=True)
            state.mkdir()
            tree.mkdir()
            (tree / "Cargo.toml").write_text("[workspace]\nmembers = []\n")
            expected_build = [
                "cargo",
                "build",
                "--release",
                "--locked",
                "--workspace",
                "--bins",
            ]
            expected_reconcile = [
                str(Path(builds.RECONCILE_ENV) / ".venv/bin/python"),
                "-B",
                "-m",
                "unittest",
                "discover",
                "-s",
                "tools/jq_reconcile",
                "-p",
                "test_*.py",
            ]
            with (
                patch.multiple(builds, HOME=home, STATE=state),
                patch.object(builds, "get_tree", return_value=tree),
            ):
                with patch.object(builds, "run_dev", return_value=0) as mocked:
                    self.assertEqual(
                        builds.develop(THREADS["qa"], "build-release", ["qa87"]), 0
                    )
                    self.assertEqual(mocked.call_count, 1)
                    self.assertEqual(mocked.call_args.args[2], expected_build)
                    self.assertIsNone(mocked.call_args.kwargs.get("target_profile"))

                with patch.object(builds, "run_dev", return_value=0) as mocked:
                    self.assertEqual(
                        builds.develop(THREADS["qa"], "reconcile-release", ["qa87"]), 0
                    )
                    self.assertEqual(mocked.call_count, 2)
                    first, second = mocked.call_args_list
                    self.assertEqual(first.args[2], expected_build)
                    self.assertIsNone(first.kwargs.get("target_profile"))
                    self.assertEqual(second.args[2], expected_reconcile)
                    self.assertEqual(
                        second.kwargs.get("target_profile"), "release"
                    )

                with patch.object(builds, "run_dev", return_value=101) as mocked:
                    self.assertEqual(
                        builds.develop(THREADS["qa"], "reconcile-release", ["qa87"]),
                        101,
                    )
                    self.assertEqual(mocked.call_count, 1)

    def test_run_dev_release_profile_fail_closed_and_release_only_target(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp).resolve()
            root = base / "tree"
            cache = base / "cache"
            root.mkdir()
            cache.mkdir()
            fake_rc = types.SimpleNamespace(returncode=0)
            with patch.object(builds, "run", return_value=fake_rc) as runner:
                with self.assertRaises(ops.Denied):
                    builds.run_dev(root, cache, ["true"], target_profile="release")

                release_dir = cache / "target" / "release"
                release_dir.mkdir(parents=True)
                for name in ("qsuite", "qsuited"):
                    (release_dir / name).write_bytes(b"bin")
                with self.assertRaises(ops.Denied):
                    builds.run_dev(root, cache, ["true"], target_profile="release")

                qworker = release_dir / "qworker"
                real_qworker = base / "real-qworker"
                real_qworker.write_bytes(b"bin")
                qworker.symlink_to(real_qworker)
                with self.assertRaises(ops.Denied):
                    builds.run_dev(root, cache, ["true"], target_profile="release")

                qworker.unlink()
                qworker.write_bytes(b"bin")
                debug_dir = cache / "target" / "debug"
                debug_dir.mkdir(parents=True)
                (debug_dir / "qsuite").write_bytes(b"debug-bin")

                observed = {}

                def inspect_run(_argv, **kwargs):
                    target = Path(kwargs["env"]["CARGO_TARGET_DIR"])
                    observed["target"] = target
                    observed["build_dir"] = Path(kwargs["env"]["CARGO_BUILD_BUILD_DIR"])
                    observed["entries"] = sorted(p.name for p in target.iterdir())
                    observed["release_link"] = (target / "release").resolve()
                    return fake_rc

                runner.side_effect = inspect_run
                self.assertEqual(
                    builds.run_dev(root, cache, ["true"], target_profile="release"), 0
                )
                self.assertEqual(observed["target"], observed["build_dir"])
                self.assertEqual(observed["entries"], ["release"])
                self.assertEqual(observed["release_link"], release_dir)
                self.assertFalse(observed["target"].exists())

    def test_rd_handle_validates_pkg_ops_args(self):
        for op in ("check-pkg", "test-pkg"):
            with patch.object(rd, "develop", return_value=0) as mocked:
                self.assertEqual(rd.handle(op, ["rd61", "qsuite-worker-proto"]), 0)
                mocked.assert_called_once_with(
                    rd.RD, op, ["rd61", "qsuite-worker-proto"]
                )
            for bad in (["rd61"], ["main", "qsuite-worker-proto"], ["qa61", "qsuited"]):
                with self.assertRaises(ops.Denied):
                    rd.handle(op, bad)

    def test_rd_quality_and_pkg_ops(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp).resolve()
            home = base / "home"
            state = base / "state"
            tree = base / "tree"
            (home / ".cargo/registry").mkdir(parents=True)
            state.mkdir()
            for rel, pkg, has_lib in (
                ("crates/qsuite-worker-proto", "qsuite-worker-proto", True),
                ("bins/qsuited", "qsuited", False),
            ):
                d = tree / rel / "src"
                d.mkdir(parents=True)
                (tree / rel / "Cargo.toml").write_text(
                    f'[package]\nname = "{pkg}"\nversion = "0.1.0"\n'
                )
                (d / ("lib.rs" if has_lib else "main.rs")).write_text("")
            (tree / "Cargo.toml").write_text(
                '[workspace]\nmembers = ["crates/qsuite-worker-proto", "bins/qsuited"]\n'
            )
            with (
                patch.multiple(builds, HOME=home, STATE=state),
                patch.object(builds, "get_tree", return_value=tree),
                patch.object(builds, "run_dev", return_value=0) as mocked,
            ):
                self.assertEqual(builds.develop(THREADS["rd"], "rd-quality", ["rd61"]), 0)
                cmds = [call.args[2] for call in mocked.call_args_list]
                self.assertIn(
                    [
                        "cargo",
                        "check",
                        "--locked",
                        "-p",
                        "qsuite-worker-proto",
                        "--lib",
                    ],
                    cmds,
                )
                self.assertIn(
                    [
                        "cargo",
                        "check",
                        "--locked",
                        "-p",
                        "qsuited",
                        "--bins",
                    ],
                    cmds,
                )

                mocked.reset_mock()
                self.assertEqual(
                    builds.develop(
                        THREADS["qa"], "check-pkg", ["qa61", "qsuite-worker-proto"]
                    ),
                    0,
                )
                self.assertEqual(
                    [call.args[2] for call in mocked.call_args_list],
                    [
                        [
                            "cargo",
                            "check",
                            "--locked",
                            "-p",
                            "qsuite-worker-proto",
                            "--lib",
                        ],
                        [
                            "cargo",
                            "check",
                            "--locked",
                            "-p",
                            "qsuite-worker-proto",
                            "--all-targets",
                        ],
                    ],
                )

                mocked.reset_mock()
                self.assertEqual(
                    builds.develop(THREADS["qa"], "check-pkg", ["qa61", "qsuited"]), 0
                )
                self.assertEqual(
                    [call.args[2] for call in mocked.call_args_list],
                    [
                        [
                            "cargo",
                            "check",
                            "--locked",
                            "-p",
                            "qsuited",
                            "--all-targets",
                        ]
                    ],
                )

                mocked.reset_mock()
                self.assertEqual(
                    builds.develop(THREADS["qa"], "test-pkg", ["qa61", "qsuited"]), 0
                )
                self.assertEqual(
                    [call.args[2] for call in mocked.call_args_list],
                    [
                        ["cargo", "build", "--locked", "--bin", "qworker"],
                        [
                            "cargo",
                            "nextest",
                            "run",
                            "--locked",
                            "-p",
                            "qsuited",
                            "--profile",
                            "ci",
                            "--status-level",
                            "fail",
                            "--test-threads",
                            "8",
                            "--no-fail-fast",
                        ],
                    ],
                )

                mocked.reset_mock()
                self.assertEqual(
                    builds.develop(
                        THREADS["qa"], "test-pkg", ["qa61", "qsuite-worker-proto"]
                    ),
                    0,
                )
                self.assertEqual(mocked.call_count, 1)

                for bad_pkg in ("nonexistent-pkg", "--all-targets", "../evil"):
                    with self.assertRaises(ops.Denied):
                        builds.develop(THREADS["qa"], "check-pkg", ["qa61", bad_pkg])

    def test_fingerprint_invalidation_and_bin_snapshots(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp).resolve()
            root = base / "tree"
            cache = base / "cache"
            (root / "crates/qsuite-core").mkdir(parents=True)
            (root / "crates/qsuite-core/Cargo.toml").write_text(
                '[package]\nname = "qsuite-core"\nversion = "0.1.0"\n'
            )
            (root / "Cargo.toml").write_text(
                '[workspace]\nmembers = ["crates/qsuite-core"]\n'
            )
            fp = cache / "target/debug/.fingerprint"
            (fp / "qsuite-core-1111").mkdir(parents=True)
            (fp / "qsuite_core-2222").mkdir(parents=True)
            (fp / "serde-3333").mkdir(parents=True)
            (cache / "target/debug/qsuite").write_bytes(b"old-cli")
            (cache / "target/debug/qworker").write_bytes(b"old-worker")

            with patch.object(builds, "tree_head", return_value="a" * 64):
                builds.invalidate_workspace_fingerprints(cache, root, "qa63", "debug")
                self.assertFalse((fp / "qsuite-core-1111").exists())
                self.assertFalse((fp / "qsuite_core-2222").exists())
                self.assertTrue((fp / "serde-3333").exists())
                self.assertFalse((cache / "target/debug/qsuite").exists())
                builds.record_build_state(cache, "qa63", "a" * 64, "debug")

                # Same (tree, sha) keeps fingerprints intact.
                (fp / "qsuite-core-4444").mkdir(parents=True)
                (cache / "target/debug/qsuite").write_bytes(b"new-cli")
                builds.invalidate_workspace_fingerprints(cache, root, "qa63", "debug")
                self.assertTrue((fp / "qsuite-core-4444").exists())
                self.assertTrue((cache / "target/debug/qsuite").exists())

                builds.snapshot_bins(cache, "qa63", "a" * 64, "debug")
                snap_dir = cache / "bins/qa63/debug"
                self.assertEqual((snap_dir / "qsuite").read_bytes(), b"new-cli")
                manifest = json.loads((snap_dir / "manifest.json").read_text())
                self.assertEqual(manifest["tree"], "qa63")
                self.assertEqual(manifest["sha"], "a" * 64)
                self.assertEqual(manifest["binaries"], ["qsuite"])

            # Switching tree or sha invalidates workspace fingerprints again.
            with patch.object(builds, "tree_head", return_value="b" * 64):
                builds.invalidate_workspace_fingerprints(cache, root, "qa63", "debug")
                self.assertFalse((fp / "qsuite-core-4444").exists())
                self.assertTrue((fp / "serde-3333").exists())
                # Snapshot for qa63 remains isolated.
                self.assertEqual((snap_dir / "qsuite").read_bytes(), b"new-cli")

    def test_ops_main_reports_sanitized_errno(self):
        for exc, expected in (
            (OSError(errno.EROFS, "Read-only file system /secret/path"), "OSError(EROFS) (check .rules and restart codex app-server)"),
            (FileNotFoundError(errno.ENOENT, "No such file /secret/path"), "FileNotFoundError(ENOENT)"),
        ):
            buf = io.StringIO()
            with (
                patch.object(ops, "dispatch", side_effect=exc),
                patch.object(sys, "stderr", buf),
                self.assertRaises(SystemExit) as ctx,
            ):
                ops.main(["who"])
            self.assertEqual(ctx.exception.code, 64)
            text = buf.getvalue()
            self.assertIn(expected, text)
            self.assertNotIn("/secret/path", text)

    def test_role_cache_and_dev_env(self):
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp).resolve()
            with patch.object(builds, "HOME", home):
                roles = ("rd", "rd2", "rd3", "rd4", "qa")
                caches = {role: builds.role_cache(THREADS[role]) for role in roles}
                self.assertEqual(len(set(caches.values())), len(roles))
                for role, cache in caches.items():
                    self.assertEqual(cache, home / ".cache/qsuite-agents" / role)
                    env = builds.dev_env(cache)
                    expected_target = str(cache / "target")
                    self.assertEqual(env["CARGO_TARGET_DIR"], expected_target)
                    self.assertEqual(env["CARGO_BUILD_BUILD_DIR"], expected_target)
                    self.assertNotIn("CARGO_NET_OFFLINE", env)

    def test_ensure_web_deps_caches_by_lockfile_hash(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            web_dir = root / "web"
            cache = root / "cache"
            web_dir.mkdir()
            cache.mkdir()
            lock = web_dir / "package-lock.json"
            lock.write_text('{"lockfileVersion": 3}\n')

            def fake_run_dev(_root, _cache, _args, *, cwd=None):
                (web_dir / "node_modules").mkdir(exist_ok=True)
                return 0

            with patch.object(builds, "run_dev", side_effect=fake_run_dev) as runner:
                self.assertEqual(builds.ensure_web_deps(web_dir, cache, "rd1"), 0)
                self.assertEqual(runner.call_count, 1)
                self.assertEqual(builds.ensure_web_deps(web_dir, cache, "rd1"), 0)
                self.assertEqual(runner.call_count, 1)
                lock.write_text('{"lockfileVersion": 3, "updated": true}\n')
                self.assertEqual(builds.ensure_web_deps(web_dir, cache, "rd1"), 0)
                self.assertEqual(runner.call_count, 2)

    def test_tree_remove_ignores_gitignored_and_rejects_dirty(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            state = root / "state"
            home = root / "home"
            home.mkdir()
            tid = THREADS["qa"]
            dest = root / ".dev-home/ops-trees" / tid / "qa1"
            dest.mkdir(parents=True)
            (dest / ".git").write_text("gitdir: /fixture/wt\n")
            flag_dir = state / tid
            flag_dir.mkdir(parents=True)
            (flag_dir / "tree-qa1").write_text("gitdir: /fixture/wt\n")
            cache_dir = home / ".cache/qsuite-agents/qa"
            bins_dir = cache_dir / "bins/qa1/debug"
            bins_dir.mkdir(parents=True)
            (bins_dir / "qsuite").write_bytes(b"bin")
            lock_stamp = cache_dir / "web-lock-qa1"
            lock_stamp.write_text("abc\n")

            calls = []

            def fake_run(argv, **kwargs):
                calls.append(argv)
                return types.SimpleNamespace(returncode=0)

            with (
                patch.multiple(builds, ROOT=root, STATE=state, HOME=home),
                patch.object(builds, "git_config"),
                patch.object(builds, "run", side_effect=fake_run),
                patch.object(builds, "output", return_value="") as out_mock,
            ):
                self.assertEqual(builds.git_action(tid, "tree-remove", ["qa1"]), 0)
                status_cmd = out_mock.call_args_list[0].args[0]
                self.assertNotIn("--ignored", status_cmd)
                self.assertIn("--untracked-files=all", status_cmd)
                self.assertIn(
                    [builds.GIT, "worktree", "remove", "--force", str(dest)], calls
                )
                self.assertFalse((flag_dir / "tree-qa1").exists())
                self.assertFalse((cache_dir / "bins/qa1").exists())
                self.assertFalse(lock_stamp.exists())

            (flag_dir / "tree-qa1").write_text("gitdir: /fixture/wt\n")
            with (
                patch.multiple(builds, ROOT=root, STATE=state, HOME=home),
                patch.object(builds, "git_config"),
                patch.object(builds, "output", return_value=" M src/lib.rs"),
                self.assertRaises(ops.Denied),
            ):
                builds.git_action(tid, "tree-remove", ["qa1"])


if __name__ == "__main__":
    unittest.main()
