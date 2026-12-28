"""Bind the CI probe and both final, network-isolated qworker probes to a release."""

import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
import urllib.request
from pathlib import Path

LIGHTGBM = "237f15e1362a5abab4be0fae14aebba7bb278763f3412a82c50ab9d1fc0dc8bd"
LIBGOMP = "f9a9ad78a8dc39c0e90a265ffa551fae6c92a40f360889b44a7e141f9a2adfb1"
ACCEPT = ", ".join([
    "application/vnd.oci.image.index.v1+json",
    "application/vnd.docker.distribution.manifest.list.v2+json",
    "application/vnd.oci.image.manifest.v1+json",
    "application/vnd.docker.distribution.manifest.v2+json",
])


def output(*args):
    return subprocess.check_output(args, text=True, timeout=60)


def check_probe(proof, build_id):
    expected = {
        "build_id": build_id,
        "lightgbm_sha256": LIGHTGBM,
        "libgomp_sha256": LIBGOMP,
        "predictions_verified": 64,
    }
    if proof != expected:
        raise ValueError(f"LightGBM probe mismatch: {proof!r}, expected {expected!r}")
    return proof


def ci_probe(binary):
    commit = output("git", "rev-parse", "HEAD").strip()
    if commit != os.environ["GITHUB_SHA"]:
        raise ValueError("wrong CI checkout for LightGBM probe")
    return {
        "commit": commit,
        "run": int(os.environ["GITHUB_RUN_ID"]),
        "runtime": check_probe(json.loads(output(binary, "check-lightgbm")), "dev-linux-x86_64"),
    }


def release_ci(commit, skip_ci="0"):
    # Even --skip-ci-check needs the runtime evidence for this exact main push.
    runs = json.loads(output(
        "gh", "run", "list", "--workflow", "ci.yml", "--event", "push", "--branch", "main",
        "--commit", commit, "--json", "databaseId,event,headBranch,headSha,status,conclusion",
    ))
    if not runs or not isinstance(runs, list):
        raise ValueError(f"missing main push CI for {commit}")
    latest = runs[0]
    if (latest["headSha"], latest["headBranch"], latest["event"], latest["status"]) != (
        commit, "main", "push", "completed"
    ):
        raise ValueError(f"no completed main push CI for {commit}")
    if skip_ci != "1" and latest["conclusion"] != "success":
        raise ValueError(f"no successful main push CI for {commit}")
    run = int(latest["databaseId"])
    with tempfile.TemporaryDirectory() as tmp:
        output("gh", "run", "download", str(run), "--name", "lightgbm-runtime", "--dir", tmp)
        proof = json.loads((Path(tmp) / "lightgbm-runtime.json").read_text(encoding="utf-8"))
    if proof["commit"] != commit or proof["run"] != run:
        raise ValueError("LightGBM evidence belongs to another commit or run")
    check_probe(proof["runtime"], "dev-linux-x86_64")
    return proof


def registry_digest(repo, tag):
    # The earlier registry gate has already checked the amd64 manifest and layers.
    # Resolve the immutable tag now and run its digest, never the base or latest.
    request = urllib.request.Request(
        f"http://127.0.0.1:5000/v2/{repo}/manifests/{tag}", headers={"Accept": ACCEPT}
    )
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener.open(request, timeout=5) as response:
        digest = "sha256:" + hashlib.sha256(response.read()).hexdigest()
        if response.headers.get("Docker-Content-Digest") != digest:
            raise ValueError(f"missing or mismatched manifest digest for {repo}:{tag}")
    return digest


def images(tag, repos):
    records = []
    for repo in repos:
        digest = registry_digest(repo, tag)
        raw = output(
            "docker", "run", "--rm", "--pull=never", "--platform=linux/amd64",
            "--network=none", "--read-only", "--entrypoint=/usr/local/bin/qworker",
            f"127.0.0.1:5000/{repo}@{digest}", "check-lightgbm",
        )
        proof = check_probe(json.loads(raw), f"{tag}-linux-x86_64")
        records.append({"repo": repo, "digest": digest, "runtime": proof})
    return records


def confirm(records, tag, repos):
    # Require both proofs on the caller side too, including when SSH exits 0
    # but the remote script or its output was truncated.
    if len(repos) != 2 or repos[0] == repos[1] or [r["repo"] for r in records] != repos:
        raise ValueError("expected separate master and worker LightGBM probes")
    for record in records:
        if not re.fullmatch(r"sha256:[0-9a-f]{64}", record["digest"]):
            raise ValueError("invalid image digest")
        check_probe(record["runtime"], f"{tag}-linux-x86_64")
    return records


def main():
    action, *args = sys.argv[1:]
    if action == "ci":
        return ci_probe(*args)
    if action == "release-ci":
        return release_ci(*args)
    tag, master, worker = args
    repos = [master, worker]
    if action == "images":
        return images(tag, repos)
    if action == "confirm":
        return confirm(json.load(sys.stdin), tag, repos)
    raise ValueError(f"unknown LightGBM check: {action}")


if __name__ == "__main__":
    print(json.dumps(main(), sort_keys=True))
