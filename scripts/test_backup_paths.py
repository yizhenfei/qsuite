"""Execute only the remote backup fragment, with a local Docker stub."""

import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest


class BackupMountTest(unittest.TestCase):
    def test_remote_backup_uses_verified_container_bind(self):
        deploy = Path(__file__).with_name("deploy-prod.sh").read_text()
        remote = deploy.split("<<'REMOTE_BACKUP'\n", 1)[1].split("\nREMOTE_BACKUP\n", 1)[0]
        stub = """
docker() {
  case "$*" in
    *State.Running*) echo true ;;
    *Mounts*) echo "$MOUNTS" ;;
    exec*) printf '%s\\n' "$@" ;;
    *) return 1 ;;
  esac
}
"""
        with tempfile.TemporaryDirectory(prefix="compose root ") as tmp:
            root = Path(tmp)
            name = "pre-release-abc-to-def.db"
            dest = root / "backups" / name
            bind = {"Destination": "/data/qsuite", "Source": tmp, "RW": True, "Type": "bind"}

            def run(mounts):
                return subprocess.run(
                    ["bash", "-s", "--", tmp, str(dest)],
                    cwd=tmp,
                    input=stub + remote,
                    text=True,
                    capture_output=True,
                    timeout=10,
                    env={"PATH": os.environ["PATH"], "MOUNTS": json.dumps(mounts)},
                )

            for mounts in [
                [],
                [dict(bind, RW=False)],
                [dict(bind, Source=str(root.parent))],
                [bind, {"Destination": "/data/qsuite/backups"}],
                [bind, {"Destination": "/data/qsuite/qsuited.toml"}],
            ]:
                blocked = run(mounts)
                self.assertNotEqual(blocked.returncode, 0)
                self.assertIn("cannot verify", blocked.stderr)
                self.assertFalse(blocked.stdout)
                self.assertFalse(dest.parent.exists())
            (root / "backups").symlink_to(root)
            self.assertNotEqual(run([bind]).returncode, 0)
            (root / "backups").unlink()
            ok = run([bind])
            self.assertEqual(ok.returncode, 0, ok.stderr)
            self.assertTrue(dest.parent.is_dir())
            self.assertEqual(ok.stdout.splitlines()[-4:], [
                "--config", "/data/qsuite/qsuited.toml", "--dest", f"/data/qsuite/backups/{name}"
            ])
