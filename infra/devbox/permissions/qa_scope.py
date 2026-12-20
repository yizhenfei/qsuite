"""Only QA may pass a clean tested worktree to the project's release checks."""

import json
import os
import re
import tempfile

from build_ops import get_tree
from ops import (
    QA,
    SCRIPT_ROOT,
    STATE,
    output,
    pinned,
    private,
    require,
    run,
    secure_read,
)


def isolated(label):
    require(label != "main", "QA needs its own worktree")
    tree = get_tree(QA, label)
    require(
        output(["git", "-C", str(tree), "rev-parse", "--abbrev-ref", "HEAD"]) == "HEAD",
        "detached tree required",
    )
    require(
        not output(["git", "-C", str(tree), "status", "--porcelain"]),
        "dirty QA worktree",
    )
    return tree


def head(tree):
    return output(["git", "-C", str(tree), "rev-parse", "--verify", "HEAD"])


def receipt(label):
    return private(STATE / QA / "qa-receipts") / label


def run_verified_test(label, run_test):
    tree = isolated(label)
    sha = head(tree)
    dest = receipt(label)
    dest.unlink(missing_ok=True)
    import time

    started = time.time_ns()
    rc = run_test()
    if rc:
        return rc
    require(head(isolated(label)) == sha, "HEAD changed during tests")
    with tempfile.NamedTemporaryFile(mode="w", dir=dest.parent, delete=False) as f:
        json.dump({"sha": sha, "tree": tree.stat().st_ino, "started": started}, f)
        f.flush()
        os.fsync(f.fileno())
    os.replace(f.name, dest)
    return 0


def verified(label, sha, lease=None):
    require(re.fullmatch(r"[0-9a-f]{64}", sha), "full commit required")
    tree = isolated(label)
    proof = json.loads(secure_read(receipt(label)))
    require(
        proof["tree"] == tree.stat().st_ino and sha == head(tree) == proof["sha"],
        "missing matching test result",
    )
    if lease is not None:
        require(
            lease.stat().st_mtime_ns <= proof["started"],
            "retest after the current claim",
        )
    return tree


def attest(args):
    from issues import number, report

    require(len(args) == 5, "expected issue, review revision, SHA, report and tree")
    n, rev, sha, filename, label = args
    require(re.fullmatch(r"[0-9a-f]{12}", rev))
    pinned(
        [
            "release_manager.py",
            "release_gate.py",
            "release_recovery.py",
            "release_runtime.py",
            "release_verification.py",
        ]
    )
    dest = verified(label, sha)
    code = (
        "import sys,pathlib; sys.path.insert(0," + repr(str(SCRIPT_ROOT)) + "); "
        "import release_manager as m; m.ROOT=pathlib.Path.cwd(); "
        "from argparse import Namespace; "
        "print(m.record_decision(Namespace(action='attest-baseline', number=int(sys.argv[1]),rev=sys.argv[2],body_file='-')))"
    )
    return run(
        ["/usr/bin/python3", "-I", "-B", "-c", code, number(n), rev],
        cwd=dest,
        stdin=report(filename).encode(),
        seconds=210,
    ).returncode
