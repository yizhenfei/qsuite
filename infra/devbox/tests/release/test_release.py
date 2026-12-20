import ast
import hashlib
import json
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SOURCE = Path(__file__).resolve().parents[2]
REPO = SOURCE.parents[1]


class ReleaseTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.base = Path(self.temp.name)
        shutil.copytree(SOURCE / "release", self.base / "release")
        shutil.copytree(SOURCE / "systemd", self.base / "systemd")
        shutil.copytree(REPO / "scripts", self.base / "scripts")
        (self.base / "deploy").mkdir()
        shutil.copyfile(
            REPO / "deploy/docker-compose.master.yml",
            self.base / "deploy/docker-compose.master.yml",
        )
        config = {
            "project": "/workspace/project",
            "home": "/home/dev",
            "user": "dev",
            "uid": 1000,
            "repo": "owner/project",
            "gh": "/usr/bin/gh",
            "proxy": "",
            "release_user": "release",
            "release_home": "/srv/release",
            "production_home": "/home/operator",
            "production_dir": "/data/qsuite",
            "production_host": "host.invalid",
            "production_user": "operator",
            "threads": {"release": "release-thread", "sre": "sre-thread"},
        }
        (self.base / "devbox.json").write_text(json.dumps(config))
        pins = {
            f.name: hashlib.sha256(f.read_bytes()).hexdigest()
            for f in (self.base / "scripts").iterdir()
            if f.is_file()
        }
        pins["docker-compose.master.yml"] = hashlib.sha256(
            (self.base / "deploy/docker-compose.master.yml").read_bytes()
        ).hexdigest()
        (self.base / "script-sha256.json").write_text(json.dumps(pins))

    def generate(self):
        return subprocess.run(
            [
                sys.executable,
                "-I",
                "-B",
                str(self.base / "release/generate.py"),
                "--output",
                str(self.base / "bundle"),
            ],
            capture_output=True,
            check=False,
            text=True,
        )

    def test_service_offline_observe_and_denied_writes(self):
        path = self.base / "devbox.json"
        cfg = json.loads(path.read_text())
        cfg["release_home"] = str(self.base)
        path.write_text(json.dumps(cfg))
        subprocess.run(["git", "init", "--quiet", str(self.base / "repo")], check=True)
        (self.base / "release.json").write_text(json.dumps({"enabled": False}))
        for args, expected in (
            (["observe"], "no_history"),
            (["approve"], "denied"),
            (["observe", "--enforce"], "denied"),
            (["run", "--deploy", "--target", "a" * 64], "denied"),
        ):
            proc = subprocess.run(
                [sys.executable, "-I", "-B", str(self.base / "release/service.py")],
                cwd=self.base,
                env={
                    "CREDENTIALS_DIRECTORY": str(self.base),
                    "PATH": str(Path(shutil.which("git")).parent) + ":/usr/bin:/bin",
                },
                input=json.dumps({"args": args, "marker": "", "body": ""}),
                text=True,
                capture_output=True,
                check=True,
            )
            self.assertEqual(json.loads(proc.stdout)["status"], expected, proc.stdout)

    def test_bundle_and_templates(self):
        result = self.generate()
        self.assertEqual(result.returncode, 0, result.stderr)
        bundle = self.base / "bundle"
        for path in bundle.glob("*.py"):
            ast.parse(path.read_text())
        for path in bundle.glob("*.sh"):
            subprocess.run(["bash", "-n", str(path)], check=True)
        self.assertEqual(
            {path.name for path in bundle.glob("*.sh")},
            {
                "REMOTE_REGISTRY_PREP.sh",
                "REMOTE_CHECK_WORKER_BASE.sh",
                "REMOTE_FULL.sh",
                "REMOTE_PACK.sh",
                "REMOTE_RESTART.sh",
            },
        )
        for mode in ("FULL", "PACK"):
            script = (bundle / f"REMOTE_{mode}.sh").read_text()
            self.assertEqual(script.count('method="DELETE"'), 1)
            self.assertEqual(script.count("docker push "), 1)
            self.assertEqual(script.count("registry_repair_and_push "), 2)
            self.assertEqual(script.count("verify_repo_tags "), 2)
            self.assertLess(script.index('method="DELETE"'), script.index("docker push "))
        self.assertIn("User=release", (bundle / "qsuite-release@.service").read_text())
        self.assertNotIn("@HOME@", (bundle / "qsuite-release@.service").read_text())
        self.assertTrue((bundle / "reader.py").exists())
        self.assertTrue((bundle / "backup_verify.py").exists())
        self.assertIn("backup_verify.py", (bundle / "gate.py").read_text())
        self.assertNotIn("readonly-devbox.token", (bundle / "collector.py").read_text())
        self.assertNotEqual(self.generate().returncode, 0)

    def test_preflight_allows_script_updates_and_rejects_compose_or_pin_drift(self):
        cfg = json.loads((self.base / "devbox.json").read_text())
        cfg["release_home"] = str(self.base)
        (self.base / "devbox.json").write_text(json.dumps(cfg))
        repo = self.base / "repo"
        repo.mkdir()
        git = lambda *args: subprocess.check_output(
            [
                "git",
                "-C",
                str(repo),
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.org",
                "-c",
                "commit.gpgsign=false",
                *args,
            ],
            text=True,
        ).strip()
        git("init", "-q")
        (repo / "scripts").mkdir()
        (repo / "deploy").mkdir()
        (repo / "scripts/release_manager.py").write_text("# changed manager script\n")
        (repo / "scripts/sre_probe.py").write_text("# changed probe script\n")
        shutil.copyfile(
            self.base / "deploy/docker-compose.master.yml",
            repo / "deploy/docker-compose.master.yml",
        )
        git("add", ".")
        git("commit", "-qm", "script iteration")
        sha = git("rev-parse", "HEAD")
        code = (
            "import sys; sys.path.insert(0, sys.argv[1]); "
            "from config import preflight; preflight(sys.argv[2])"
        )
        subprocess.run(
            [sys.executable, "-I", "-B", "-c", code, str(self.base / "release"), sha],
            check=True,
        )
        # Compose drift in candidate must be rejected.
        (repo / "deploy/docker-compose.master.yml").write_text("services: {}\n")
        git("add", ".")
        git("commit", "-qm", "compose change")
        bad_compose = git("rev-parse", "HEAD")
        res = subprocess.run(
            [sys.executable, "-I", "-B", "-c", code, str(self.base / "release"), bad_compose],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertNotEqual(res.returncode, 0)
        # Installed script drift must still be rejected by pins().
        with (self.base / "scripts/release_manager.py").open("a") as out:
            out.write("\n# tampered\n")
        res = subprocess.run(
            [sys.executable, "-I", "-B", "-c", code, str(self.base / "release"), sha],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertNotEqual(res.returncode, 0)

    def test_guard_python_only_runs_installed_script(self):
        cfg = json.loads((self.base / "devbox.json").read_text())
        cfg["release_home"] = str(self.base)
        (self.base / "devbox.json").write_text(json.dumps(cfg))
        repo = self.base / "repo"
        repo.mkdir()
        subprocess.run(
            [
                "git",
                "-C",
                str(repo),
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.org",
                "-c",
                "commit.gpgsign=false",
                "init",
                "-q",
            ],
            check=True,
        )
        (repo / "scripts").mkdir()
        (repo / "scripts/release_manager.py").write_text("raise SystemExit(99)\n")
        subprocess.run(
            [
                "git",
                "-C",
                str(repo),
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.org",
                "-c",
                "commit.gpgsign=false",
                "add",
                ".",
            ],
            check=True,
        )
        subprocess.run(
            [
                "git",
                "-C",
                str(repo),
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.org",
                "-c",
                "commit.gpgsign=false",
                "commit",
                "-qm",
                "candidate",
            ],
            check=True,
        )
        sha = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
        proc = subprocess.run(
            [
                sys.executable,
                "-I",
                "-B",
                str(self.base / "release/guard-python"),
                str(repo / "scripts/release_manager.py"),
                "recheck",
                "--target",
                sha,
                "--previous",
                "a" * 12,
            ],
            cwd=repo,
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(proc.returncode, 64)

    def test_drift_fails_before_output(self):
        with (self.base / "scripts/release_runtime.py").open("a") as output:
            output.write("\n# drift\n")
        self.assertNotEqual(self.generate().returncode, 0)
        self.assertFalse((self.base / "bundle").exists())

    def test_policy_rejects_bypasses(self):
        code = """import sys
sys.path.insert(0, sys.argv[1])
from policy import validate,active
for args in [['run','--deploy','--target','a'*64,'--skip-ci'], ['approve'], ['run','--target','a'*64], ['verify-backup','--all']]:
    try: validate(args)
    except ValueError: pass
    else: raise AssertionError(args)
validate(['run','--deploy','--target','a'*64])
validate(['verify-backup'])
try: active(dict(enabled=True,thread='qa-thread',name='release',project='/workspace/project',pending={'marker':'[heartbeat release 0123456789abcdef]'}),'[heartbeat release 0123456789abcdef]')
except ValueError: pass
else: raise AssertionError('QA authorized')
"""
        subprocess.run(
            [sys.executable, "-I", "-B", "-c", code, str(self.base / "release")],
            check=True,
        )


if __name__ == "__main__":
    unittest.main()
