"""Test private staging and upgrade behavior without accessing any live account."""

import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(HERE))
import bundle
import configuration as config
import install


class ConfigTests(unittest.TestCase):
    def setUp(self):
        self.cfg = config.read_config(HERE / "config.example.toml", live=False)

    def test_production_values_are_required(self):
        with self.assertRaises(ValueError):
            config.validate(self.cfg, live=True)

    def test_unsafe_values_are_rejected(self):
        values = (
            ("home", "/tmp/../root"),
            ("release_user", self.cfg["user"]),
            ("production_user", "root"),
            ("project", "/srv/test\nExecStart=bad"),
            ("repo", "wrong/project"),
            ("gh", "/tmp/test/gh"),
            ("uid", True),
            ("proxy", "http://user:secret@localhost:1234"),
            ("production_host", "example.org"),
            ("source_ip", "0.0.0.0"),
            ("interval_seconds", 0),
            ("approval_timeout_seconds", False),
            ("token", "dummy"),
            ("release_home", self.cfg["project"] + "/write"),
        )
        for k, v in values:
            with self.subTest(key=k), self.assertRaises((TypeError, ValueError)):
                config.validate(self.cfg | {k: v})

    def test_thread_conflict(self):
        threads = self.cfg["threads"]
        for bad in (
            {},
            {k: v for k, v in threads.items() if k != "rd"},
            threads | {"rd2": threads["rd"]},
            threads | {"alerts": threads["release"]},
            {k: v for k, v in threads.items() if k != "rd2"}
            | {"rd3": "00000000-0000-4000-8000-000000000007"},
            threads | {"rd9": "00000000-0000-4000-8000-000000000009"},
            threads | {"rd1": "00000000-0000-4000-8000-000000000010"},
            threads
            | {
                "rd3": "00000000-0000-4000-8000-000000000007",
                "rd4": "00000000-0000-4000-8000-000000000007",
            },
        ):
            with self.subTest(keys=sorted(bad)), self.assertRaises(ValueError):
                config.validate(self.cfg | {"threads": bad})

    def test_dynamic_rd_counts(self):
        base = {k: v for k, v in self.cfg["threads"].items() if k != "rd2"}
        one_rd = config.validate(self.cfg | {"threads": base})
        self.assertEqual(config.rd_roles(one_rd["threads"]), ("rd",))
        four_rd_threads = self.cfg["threads"] | {
            "rd3": "00000000-0000-4000-8000-000000000007",
            "rd4": "00000000-0000-4000-8000-000000000008",
        }
        four_rd = config.validate(self.cfg | {"threads": four_rd_threads})
        self.assertEqual(config.rd_roles(four_rd["threads"]), ("rd", "rd2", "rd3", "rd4"))
        self.assertEqual(
            config.secondary_rd_roles(four_rd["threads"]), ("rd2", "rd3", "rd4")
        )
        self.assertEqual(
            config.roles_of(four_rd["threads"]),
            ("rd", "rd2", "rd3", "rd4", "qa", "sre", "release"),
        )


class StageTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        temp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(temp.cleanup)
        cls.stage = Path(temp.name).resolve()
        cls.cfg = config.read_config(HERE / "config.example.toml", live=False)
        bundle.render(cls.stage, cls.cfg)
        cls.lib = cls.stage / "system" / bundle.LIB
        cls.user = cls.stage / "user"

    def test_original_prompt_second_paragraph_and_scoped_bindings(self):
        jobs = self.user / bundle.STATE / "jobs"
        self.assertEqual({p.stem for p in jobs.glob("*.json")}, set(config.ROLES))
        for role in config.ROLES:
            job = json.loads((jobs / f"{role}.json").read_text())
            self.assertEqual(job["thread"], self.cfg["threads"][role])
            self.assertFalse(job["enabled"])
            self.assertIsNone(job["pending"])
            self.assertEqual(job["seconds"], 300)
            self.assertEqual(job["prompt"], config.prompts()[role])
            self.assertNotIn("立即执行首轮", job["prompt"])
            self.assertEqual(
                (self.user / ".config/heartbeat" / f"{role}.txt").read_text().strip(),
                job["prompt"],
            )
        self.assertEqual(config.prompts()["rd"], config.prompts()["rd2"])
        self.assertIn(
            "reports/rd2/", (self.user / bundle.RUNTIME / "env/rd2.md").read_text()
        )
        for role in ("rd", "rd2", "qa"):
            env_text = (self.user / bundle.RUNTIME / f"env/{role}.md").read_text()
            self.assertIn(f"~/.cache/qsuite-agents/{role}/target", env_text)
            self.assertIn("scripts/gh-issue-flow.sh", env_text)
        sre_env = (self.user / bundle.RUNTIME / "env/sre.md").read_text()
        self.assertIn("/usr/local/bin/qsuite-ops inspect", sre_env)
        self.assertIn("`gh`", sre_env)
        self.assertFalse((self.user / bundle.RUNTIME / "trial.py").exists())
        for name in ("common", "sre", "release"):
            self.assertTrue(
                (self.user / f".codex/rules/qsuite-devbox-{name}.rules").is_file()
            )
        for name in ("rd", "qa"):
            self.assertFalse(
                (self.user / f".codex/rules/qsuite-devbox-{name}.rules").exists()
            )
        self.assertTrue((self.lib / "permissions/ops.py").is_file())
        for removed in ("rd.py", "build_ops.py", "qa_scope.py", "issues.py"):
            self.assertFalse((self.lib / "permissions" / removed).exists())
        self.assertFalse((self.user / bundle.STATE / "tools-trial.json").exists())

    def test_access_fragments_use_separate_identities_only(self):
        for role, entry in (("release", "gate.py"), ("sre", "reader.py")):
            ssh = (self.stage / "access" / (role + ".conf")).read_text()
            key = (self.stage / "access" / (role + ".authorized_keys.in")).read_text()
            self.assertIn("qsuite_" + role + "_ed25519", ssh)
            self.assertIn("StrictHostKeyChecking yes", ssh)
            self.assertIn('from="' + self.cfg["source_ip"] + '",restrict,command=', key)
            self.assertTrue(key.endswith(entry + '" @PUBLIC_KEY@\n'))
        self.assertEqual(len(list((self.stage / "access").iterdir())), 4)

    def test_content_pins_and_units(self):
        self.assertFalse((self.lib / "build-input-sha256.json").exists())
        manifest = json.loads((self.lib / "script-sha256.json").read_text())
        for name, value in manifest.items():
            folder = "deploy" if name == "docker-compose.master.yml" else "scripts"
            self.assertEqual(value, bundle.digest(config.ROOT / folder / name))
        for name in bundle.UNITS:
            text = (self.stage / "system/etc/systemd/system" / name).read_text()
            self.assertNotRegex(text, r"@[A-Z_]+@")
        release_unit = (
            self.stage / "system/etc/systemd/system/qsuite-release@.service"
        ).read_text()
        for directive in (
            "NoNewPrivileges=yes",
            "ProtectSystem=strict",
            "ProtectControlGroups=true",
            "RestrictRealtime=true",
        ):
            self.assertIn(directive, release_unit)
        self.assertNotRegex(
            release_unit, r"(?m)^\s*(RestrictSUIDSGID|ProtectKernelTunables)\s*="
        )
        for name in bundle.COMMANDS:
            self.assertTrue(
                os.access(self.stage / "system/usr/local/bin" / name, os.X_OK)
            )
        for path in self.user.rglob("*"):
            if path.is_file():
                self.assertEqual(path.stat().st_mode & 0o077, 0)

    def test_role_and_release_entrypoints_refuse_unknown_caller(self):
        for name in bundle.COMMANDS:
            result = subprocess.run(
                [
                    sys.executable,
                    "-I",
                    "-B",
                    str(self.stage / "system/usr/local/bin" / name),
                    "who",
                ],
                capture_output=True,
                check=False,
                cwd=self.stage,
                env={},
            )
            self.assertNotEqual(result.returncode, 0)
            self.assertNotIn(b"Traceback", result.stderr)

    def test_bootstrap_private_runtime_offline(self):
        args = [
            sys.executable,
            "-I",
            "-B",
            str(self.user / bundle.RUNTIME / "heartbeat.py"),
        ]
        result = subprocess.run(
            [*args, "list"],
            env={"HOME": str(self.user)},
            text=True,
            check=True,
            capture_output=True,
        )
        self.assertEqual(len(result.stdout.splitlines()), 5)
        self.assertTrue(all("paused 300s" in row for row in result.stdout.splitlines()))

    def test_generated_production_no_shell(self):
        for entry in ("reader.py", "gate.py"):
            for command in ("id", "internal-sftp", ""):
                proc = subprocess.run(
                    [
                        sys.executable,
                        "-I",
                        "-B",
                        str(self.stage / "production" / entry),
                    ],
                    input=b"",
                    capture_output=True,
                    env={"SSH_ORIGINAL_COMMAND": command},
                    check=False,
                )
                self.assertNotEqual(proc.returncode, 0)
                self.assertFalse(proc.stdout)
                self.assertNotIn(b"Traceback", proc.stderr)

    def test_upgrade_keeps_results_and_wont_rebind_or_clear_pending(self):
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp).resolve()
            jobs = home / bundle.STATE / "jobs"
            jobs.mkdir(parents=True)
            fresh = home / "fresh"
            shutil.copytree(self.user, fresh)
            p = bundle.STATE / "jobs/rd.json"
            old = json.loads((fresh / p).read_text())
            for bad in (
                {"enabled": True},
                {"pending": {"marker": "unknown"}},
                {"thread": self.cfg["threads"]["qa"]},
            ):
                (home / p).write_text(json.dumps(old | bad))
                with self.assertRaises(ValueError):
                    install.existing_jobs(home, self.cfg, fresh)
            (home / p).write_text(json.dumps(old | {"prompt": "old", "completed": 42}))
            install.existing_jobs(home, self.cfg, fresh)
            new = json.loads((fresh / p).read_text())
            self.assertEqual(new["completed"], 42)
            self.assertEqual(new["prompt"], old["prompt"])

    def test_four_rd_stage_and_upgrade_from_two_rd(self):
        four_cfg = config.validate(
            self.cfg
            | {
                "threads": self.cfg["threads"]
                | {
                    "rd3": "00000000-0000-4000-8000-000000000007",
                    "rd4": "00000000-0000-4000-8000-000000000008",
                }
            }
        )
        with tempfile.TemporaryDirectory() as tmp:
            stage = Path(tmp).resolve() / "stage"
            bundle.render(stage, four_cfg)
            user = stage / "user"
            jobs = user / bundle.STATE / "jobs"
            expected_roles = ("rd", "rd2", "rd3", "rd4", "qa", "sre", "release")
            self.assertEqual({p.stem for p in jobs.glob("*.json")}, set(expected_roles))
            rd_prompts = {
                role: json.loads((jobs / f"{role}.json").read_text())["prompt"]
                for role in ("rd", "rd2", "rd3", "rd4")
            }
            self.assertEqual(len(set(rd_prompts.values())), 1)
            self.assertIn(
                "reports/rd3/", (user / bundle.RUNTIME / "env/rd3.md").read_text()
            )
            self.assertIn(
                "reports/rd4/", (user / bundle.RUNTIME / "env/rd4.md").read_text()
            )
            self.assertIn(
                "本轮身份为 rd3", (user / bundle.RUNTIME / "env/rd3.md").read_text()
            )
            self.assertIn(
                "本轮身份为 rd4", (user / bundle.RUNTIME / "env/rd4.md").read_text()
            )
            self.assertIn(
                "~/.cache/qsuite-agents/rd3/target",
                (user / bundle.RUNTIME / "env/rd3.md").read_text(),
            )
            listed = subprocess.run(
                [
                    sys.executable,
                    "-I",
                    "-B",
                    str(user / bundle.RUNTIME / "heartbeat.py"),
                    "list",
                ],
                env={"HOME": str(user)},
                text=True,
                check=True,
                capture_output=True,
            )
            self.assertEqual(len(listed.stdout.splitlines()), 7)
            self.assertTrue(
                all("paused 300s" in row for row in listed.stdout.splitlines())
            )
            # Upgrade from existing 2-RD jobs keeps rd counters while adding rd3/rd4 paused.
            home = Path(tmp).resolve() / "home"
            (home / bundle.STATE / "jobs").mkdir(parents=True)
            old_rd = json.loads((self.user / bundle.STATE / "jobs/rd.json").read_text())
            (home / bundle.STATE / "jobs/rd.json").write_text(
                json.dumps(old_rd | {"completed": 17})
            )
            fresh = Path(tmp).resolve() / "fresh"
            shutil.copytree(user, fresh)
            install.existing_jobs(home, four_cfg, fresh)
            self.assertEqual(
                json.loads((fresh / bundle.STATE / "jobs/rd.json").read_text())[
                    "completed"
                ],
                17,
            )
            self.assertFalse(
                json.loads((fresh / bundle.STATE / "jobs/rd3.json").read_text())[
                    "enabled"
                ]
            )
            self.assertFalse(
                json.loads((fresh / bundle.STATE / "jobs/rd4.json").read_text())[
                    "enabled"
                ]
            )

    def test_transaction_and_repeat_install(self):
        with tempfile.TemporaryDirectory() as tmp:
            dest = Path(tmp).resolve()
            p = Path(".local/bin/heartbeat")
            with (
                self.assertRaisesRegex(RuntimeError, "fixture"),
                install.install_files(self.user, dest, system=False, upgrade=False),
            ):
                self.assertTrue((dest / p).is_file())
                raise RuntimeError("fixture")
            self.assertFalse((dest / p).exists())
            for attempt in range(2):
                with install.install_files(
                    self.user, dest, system=False, upgrade=False
                ) as count:
                    self.assertEqual(count == 0, attempt == 1)
            (dest / p).write_text("local version")
            with (
                self.assertRaises(ValueError),
                install.install_files(self.user, dest, system=False, upgrade=False),
            ):
                self.fail("unexpected write")
            with (
                self.assertRaises(RuntimeError),
                install.install_files(self.user, dest, system=False, upgrade=True),
            ):
                raise RuntimeError("fixture")
            self.assertEqual((dest / p).read_text(), "local version")

    def test_collision_via_symlink_is_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            dest = Path(tmp).resolve()
            (dest / ".local").symlink_to(self.stage)
            with (
                self.assertRaises(ValueError),
                install.install_files(self.user, dest, system=False, upgrade=True),
            ):
                self.fail("symlink followed")
            self.assertFalse((dest / ".config").exists())
