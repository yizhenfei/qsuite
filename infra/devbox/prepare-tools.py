"""Export only the offline tool inputs used by the release verification sandbox."""

import argparse
import os
import shutil
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from configuration import ROOT, read_config


def export(cfg, output):
    home = Path(cfg["home"])
    sources = {
        "rust": home / ".rustup/toolchains/stable-x86_64-unknown-linux-gnu",
        "registry": home / ".cargo/registry",
        "bin/node": home / ".local/bin/node",
        "bin/cargo-nextest": home / ".local/bin/cargo-nextest",
        "lib/npm": home / ".local/lib/node_modules/npm",
        "npm-cache": home / ".npm/_cacache",
        "python": home / ".local/share/uv/python",
        "reconcile/.venv": Path(cfg["reconcile_env"]) / ".venv",
    }
    for path in sources.values():
        if not path.exists():
            raise FileNotFoundError(path)
        if output.is_relative_to(path.resolve()):
            raise ValueError("cannot stage inside an input directory")
    if output.is_relative_to(ROOT) or output.exists() or output.is_symlink():
        raise ValueError("choose an unused destination outside the repository")
    with tempfile.TemporaryDirectory(dir=output.parent) as tmp:
        dest = Path(tmp)
        for name, src in sources.items():
            target = dest / name
            target.parent.mkdir(parents=True, exist_ok=True)
            if src.is_dir():
                shutil.copytree(src, target, symlinks=True)
            else:
                shutil.copy2(src, target)
        (dest / "bin/npm").symlink_to("../lib/npm/bin/npm-cli.js")
        for name in (
            "rust/bin/cargo",
            "bin/node",
            "bin/npm",
            "bin/cargo-nextest",
            "reconcile/.venv/bin/python",
        ):
            if not os.access(dest / name, os.X_OK):
                raise ValueError(f"missing tool: {name}")
        os.rename(dest, output)


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    config = read_config(args.config, live=True)
    if os.getuid() != config["uid"] or Path.home() != Path(config["home"]):
        parser.error("run as the configured developer")
    export(config, args.output.resolve())
