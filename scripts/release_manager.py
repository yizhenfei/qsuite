import argparse
import fcntl
import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path

sys.dont_write_bytecode = True
if __package__:
    from . import release_gate, release_recovery, release_runtime, release_verification
else:
    import release_gate
    import release_recovery
    import release_runtime
    import release_verification

ROOT = Path(__file__).resolve().parents[1]
REPO = "yizhenfei/qsuite"
FLOW = ROOT / "scripts/gh-issue-flow.sh"
SHA = r"(?:[0-9a-f]{40}|[0-9a-f]{64})"
PROPOSAL = re.compile(
    rf"<!-- qsuite-release: (deploy|resume) base=({SHA}) target=({SHA}) block=(-|[0-9a-f]{{32}}) -->"
)
CI_JOBS = {
    "Format & Invariant Guards",
    "Web Typecheck & Build",
    "JoinQuant Reconcile Offline Tests",
    "Rust Clippy & Nextest (Linux x86_64)",
}


def command(*args, content=None, timeout=60):
    result = subprocess.run(
        args,
        cwd=ROOT,
        text=True,
        input=content,
        check=False,
        capture_output=True,
        timeout=timeout,
        env={k: v for k, v in os.environ.items() if k != "QSUITE_RELEASE_TOKEN"},
    )
    if result.returncode:
        raise RuntimeError(f"{Path(args[0]).name} {args[1]} failed ({result.returncode})")
    return result.stdout.strip()


def git(*args):
    return command("git", *args)


def gh_json(*args):
    return json.loads(command("gh", *args))


def api(endpoint):
    return gh_json("api", f"repos/{REPO}/{endpoint}")


def trusted_logins():
    meta = gh_json("repo", "view", REPO, "--json", "owner,assignableUsers")
    return {meta["owner"]["login"], *(u["login"] for u in meta["assignableUsers"])}


def get_issue(number):
    return gh_json(
        "issue",
        "view",
        str(number),
        "-R",
        REPO,
        "--json",
        "number,title,state,stateReason,body,comments,labels,author,url",
    )


def fetch_main():
    url = git("remote", "get-url", "origin").removesuffix(".git")
    if url not in (f"https://github.com/{REPO}", f"git@github.com:{REPO}", f"ssh://git@github.com/{REPO}"):
        raise ValueError("Unexpected release origin")
    git("fetch", "--no-tags", "--no-write-fetch-head", "origin", "refs/heads/main:refs/remotes/origin/main")
    return git("rev-parse", "--verify", "refs/remotes/origin/main^{commit}")


def resolve_base(state):
    short = state["sha"]
    if not re.fullmatch("[0-9a-f]{7,64}", short):
        raise ValueError("Unrecognized deployed SHA")
    return git("rev-parse", "--verify", "--end-of-options", short + "^{commit}")


class FailedCI(ValueError):
    pass


def green_run(sha, *, details=None):
    payload = api(f"actions/workflows/ci.yml/runs?branch=main&event=push&head_sha={sha}&per_page=100")
    runs = [
        r
        for r in payload["workflow_runs"]
        if r["head_sha"] == sha
        and r["head_branch"] == "main"
        and r["event"] == "push"
        and r["path"] == ".github/workflows/ci.yml"
        and (r.get("head_repository") or {}).get("full_name") == REPO
    ]
    if not runs:
        return None
    latest = max(runs, key=lambda r: r["id"])
    if latest["status"] != "completed":
        return None
    run_id = int(latest["id"])
    if latest["conclusion"] != "success":
        raise FailedCI(f"Main CI run {run_id} did not pass for {sha}")
    jobs = api(f"actions/runs/{run_id}/jobs?filter=latest&per_page=100")["jobs"]
    ok = {
        job["name"]
        for job in jobs
        if job["status"] == "completed" and job["conclusion"] == "success" and job["head_sha"] == sha
    }
    if not CI_JOBS <= ok:
        raise FailedCI(f"Main CI run {run_id} lacks successful required jobs for {sha}")
    if details is not None:
        details["ci_attempt"] = int(latest.get("run_attempt", 1))
    return run_id


def key_for(kind, base, target, block="-"):
    return f"<!-- qsuite-release: {kind} base={base} target={target} block={block} -->"


def revision(issue):
    text = f"{issue['number']}:{issue['title']}:{issue['body'] or ''}"
    return hashlib.sha256(text.encode()).hexdigest()[:12]


def release_requests():
    limit = 200
    while True:
        requests = gh_json(
            "issue",
            "list",
            "-R",
            REPO,
            "--state",
            "all",
            "--label",
            "release",
            "--limit",
            str(limit),
            "--json",
            "number,body,author",
        )
        if len(requests) < limit:
            return requests
        limit *= 2


def find_request(key, trusted, candidates=None):
    if candidates is None:
        candidates = release_requests()
    ids = [
        item["number"]
        for item in candidates
        if item["author"]["login"] in trusted and (item.get("body") or "").startswith(key + "\n")
    ]
    if len(ids) > 1:
        raise ValueError("Multiple matching release reviews")
    if not ids:
        return None
    item = get_issue(ids[0])
    if not (item.get("body") or "").startswith(key + "\n") or item["author"]["login"] not in trusted:
        raise ValueError("Release request changed during review")
    return item


def decision_record(issue, name, trusted):
    if not issue:
        return False
    marker = f"<!-- issue-flow: {name} rev={revision(issue)} -->"
    for comment in issue["comments"]:
        text = comment.get("body") or ""
        if (
            (comment.get("author") or {}).get("login") in trusted
            and text.startswith(marker + "\n")
            and text[len(marker) :].strip()
        ):
            return True
    return False


def has_approval(issue, trusted):
    return bool(
        issue
        and issue["state"] == "CLOSED"
        and issue["stateReason"] == "COMPLETED"
        and decision_record(issue, "release-approved", trusted)
    )


def submissions(trusted):
    pages = gh_json("api", "--paginate", "--slurp", f"repos/{REPO}/issues/comments?per_page=100")
    if not isinstance(pages, list) or not pages or not all(isinstance(page, list) for page in pages):
        raise ValueError("Incomplete repository QA evidence")
    return release_gate.qa_index((row for page in pages for row in page), trusted)


def _qualification(result, trusted, requests, records):
    target = result["target"]
    if result["docs_only"]:
        return dict(result, status="docs_only")
    if not result["manager_available"]:
        return dict(result, status="blocked", reason="Candidate lacks the release manager")
    try:
        result["ci_run"] = green_run(target, details=result)
    except FailedCI as error:
        return dict(result, status="ci_failed", reason=str(error))
    if not result["ci_run"]:
        return dict(result, status="waiting_ci")
    key = key_for("deploy", result["base"], target)
    issue = find_request(key, trusted, requests)
    result.update(request=key, review=issue and issue["number"])
    if result["legacy"] and not decision_record(issue, "release-baseline-qa", trusted):
        return dict(result, status="baseline_qa_required")
    record = records.get(target)
    required = set(release_verification.required(result["direct_paths"]))
    result["suites"] = sorted(required)
    if record and record.get("identity") == release_verification.identity(result):
        result["suites"] = sorted(required | set(record["suites"]))
        result["verification"] = record["status"]
        if record["status"] != "passed":
            return dict(result, status="verification_failed")
    if (issue or result["risk"] != "normal" or result["legacy"]) and not has_approval(issue, trusted):
        return dict(result, status="needs_review")
    return dict(result, status="ready")


def _select(base, head, deployed, trusted, *, pinned=None, failed_target=None):
    steps = release_gate.first_parent_steps(ROOT, base, head)
    if pinned:
        if pinned not in steps:
            raise ValueError("Pinned release is not on the current main first-parent chain")
        steps = steps[: steps.index(pinned) + 1]
    failed_idx = steps.index(failed_target) if failed_target and failed_target in steps else None
    changes = release_gate.inspect_history(
        ROOT, base, steps, get_issue, trusted, submissions=lambda: submissions(trusted)
    )
    common = {"base": base, "head": head, "deployed": deployed}
    candidates = []
    deferred = []
    for idx, target in enumerate(steps):
        try:
            change = next(changes)
        except ValueError as error:
            if pinned:
                raise
            deferred.append({"target": target, "status": "blocked", "reason": str(error)})
            break
        if failed_idx is not None and idx <= failed_idx:
            continue
        if not change["manager_available"] and target != steps[-1]:
            continue
        candidate = dict(common, target=target, **change)
        candidates.append(candidate)
        # The first manager commit is the finite end of the one-time historical review.
        if change["legacy"] and change["manager_available"]:
            if pinned and target != pinned:
                raise ValueError("Cannot extend a historical approval to a later candidate")
            break
    if not candidates:
        return dict(common, **deferred[0]) if deferred else None
    if candidates[-1]["docs_only"]:
        if failed_target:
            return dict(common, **deferred[0]) if deferred else None
        return dict(candidates[-1], status="docs_only") if not deferred else dict(common, **deferred[0])
    requests = release_requests()
    records = load("verification") or {}
    records = records["results"] if records.get("base") == base else {}
    # A manager-raised risk is not erased by appending an unrelated commit.
    escalated = False
    review_targets = {
        header[3]
        for item in requests
        if (item.get("author") or {}).get("login") in trusted
        and (header := PROPOSAL.fullmatch((item.get("body") or "").partition("\n")[0]))
        and header[1] == "deploy"
    }
    for candidate in candidates:
        if candidate["target"] in review_targets:
            escalated = True
        if escalated:
            candidate["risk"] = "review"
            candidate["reasons"].append("release_review_in_range")
    selected = None
    for candidate in reversed(candidates):
        if candidate["docs_only"]:
            break
        if failed_target and candidate["target"] == failed_target:
            continue
        result = _qualification(candidate, trusted, requests, records)
        if pinned:
            return result
        if selected is None:
            selected = dict(common, **deferred[0]) if deferred else result
        if result["status"] == "ready":
            if deferred:
                result["deferred"] = deferred
            return result
        deferred.append({k: result[k] for k in ("target", "status", "reason", "review") if k in result})
    return selected


def plan(*, pinned=None, previous=None):
    head = fetch_main()
    state = release_runtime.deployed_state()
    base = resolve_base(state)
    target = pinned or head
    image_id_matches = bool(state.get("image_id_matches", state["image_matches"]))
    result = {"base": base, "deployed": state["sha"], "target": target, "head": head}
    if pinned:
        if not (
            re.fullmatch(SHA, target)
            and state["busy"]
            and state["blocked"]
            and state["blocked_target"] == target
            and state["sha"] == previous
        ):
            raise ValueError("Release lock or version changed during build")
        if not (state["image_matches"] or (state.get("healing") and image_id_matches)):
            return dict(result, status="version_mismatch")
        selected = _select(base, head, state["sha"], trusted_logins(), pinned=pinned)
        if state.get("healing") and selected:
            selected["auto_heal"] = True
        return selected
    elif state["busy"]:
        return dict(result, status="busy")
    elif state["blocked"]:
        mode = state.get("mode", "paused")
        failures = int(state.get("failures", 2))
        failed_target = state["blocked_target"]
        key = key_for("resume", base, failed_target, state["block_id"])
        trusted = trusted_logins()
        issue = find_request(key, trusted)
        if mode != "degraded" or failures >= 2:
            return dict(
                result,
                status="resume_ready" if has_approval(issue, trusted) and image_id_matches else "paused",
                request=key,
                review=issue and issue["number"],
                target=failed_target,
                block_id=state["block_id"],
                failures=failures,
                mode="paused",
                image_matches=state["image_matches"],
                image_id_matches=image_id_matches,
            )
        if not image_id_matches:
            return dict(result, status="version_mismatch")
        if has_approval(issue, trusted):
            return dict(
                result,
                status="resume_ready",
                request=key,
                review=issue["number"],
                target=failed_target,
                block_id=state["block_id"],
                failures=failures,
                mode="degraded",
                image_matches=state["image_matches"],
                image_id_matches=image_id_matches,
            )
        if head != base and head != failed_target:
            selected = _select(base, head, state["sha"], trusted, failed_target=failed_target)
            if selected is not None and selected["status"] != "docs_only":
                return dict(
                    selected,
                    auto_heal=True,
                    recovering_from=failed_target,
                    prior_failures=1,
                    block_id=state["block_id"],
                )
        return dict(
            result,
            status="degraded",
            target=failed_target,
            block_id=state["block_id"],
            failures=1,
            auto_heal_allowed=True,
            request=key,
            review=issue and issue["number"],
            image_matches=state["image_matches"],
            image_id_matches=image_id_matches,
        )
    if not state["image_matches"]:
        return dict(result, status="version_mismatch")
    if target == base:
        return dict(result, status="idle")
    return _select(base, head, state["sha"], trusted_logins(), pinned=pinned)


def verify_candidate(args):
    summary = read_body(args.body_file)
    lock = state_file("verification").with_suffix(".lock")
    lock.parent.mkdir(mode=0o700, exist_ok=True)
    with lock.open("a") as stream:
        fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        candidate = plan()
        if (
            candidate["status"] not in ("ready", "needs_review", "verification_failed")
            or args.target != candidate["target"]
            or args.base != candidate["base"]
        ):
            raise ValueError("No matching candidate for verification")
        suites = sorted(set(candidate.get("suites", [])) | set(args.suite))
        if not suites or not set(suites) <= set(release_verification.SUITES):
            raise ValueError("Verification requires a supported regression suite")
        reports = load("verification") or {}
        if reports.get("base") != args.base:
            reports = {"base": args.base, "results": {}}
        entry = {
            "identity": release_verification.identity(candidate),
            "suites": suites,
            "status": "started",
            "assessment": summary,
        }
        reports["results"][args.target] = entry
        save("verification", reports)
        try:
            with checkout(args.target) as tree:
                release_verification.run(tree, args.target, suites)
        except (OSError, ValueError, RuntimeError, subprocess.SubprocessError):
            entry["status"] = "failed"
            save("verification", reports)
            raise
        entry.update(status="passed", verified_at=int(time.time()))
        save("verification", reports)
        return dict(status="verified", suites=suites, **entry["identity"])


def read_body(path):
    text = sys.stdin.read() if path == "-" else Path(path).read_text(encoding="utf-8")
    if not text.strip():
        raise ValueError("Empty release evidence")
    return text.strip()


def request_review(args):
    decision = plan()
    if decision["status"] not in (
        "ready",
        "needs_review",
        "baseline_qa_required",
        "paused",
        "degraded",
    ):
        raise ValueError("No actionable release decision")
    if decision["target"] != args.target:
        raise ValueError("Candidate changed; refresh the plan")
    if decision["review"]:
        return {"status": "already_requested", "review": decision["review"]}
    summary = read_body(args.body_file)
    labels = json.loads(
        command("gh", "label", "list", "-R", REPO, "--search", "release", "--json", "name") or "[]"
    )
    if not any(label["name"] == "release" for label in labels):
        command("gh", "label", "create", "release", "-R", REPO, "--color", "0e8a16")
    if find_request(decision["request"], trusted_logins()):
        raise ValueError("A review already exists; refresh the plan")
    details = json.dumps(decision, indent=2, ensure_ascii=False)
    title = f"Release {decision['base'][:12]} → {decision['target'][:12]} ({decision['status']})"
    url = command(
        "gh",
        "issue",
        "create",
        "-R",
        REPO,
        "--label",
        "release",
        "--label",
        "status:needs-human",
        "--title",
        title,
        "--body-file",
        "-",
        content=f"{decision['request']}\n{summary}\n\n    " + details.replace("\n", "\n    "),
    )
    return {"status": "requested", "url": url}


def record_decision(args):
    issue = get_issue(args.number)
    trusted = trusted_logins()
    header = PROPOSAL.fullmatch((issue.get("body") or "").partition("\n")[0])
    if (
        not header
        or issue["author"]["login"] not in trusted
        or issue["state"] != "OPEN"
        or revision(issue) != args.rev
        or "release" not in {item["name"] for item in issue["labels"]}
        or {item["name"] for item in issue["labels"] if item["name"].startswith("status:")}
        != {"status:needs-human"}
    ):
        raise ValueError("Not a current release review")
    kind, base, target, block = header.groups()
    text = read_body(args.body_file)
    if kind == "deploy":
        candidate = release_gate.inspect_range(
            ROOT, base, target, get_issue, trusted, submissions=lambda: submissions(trusted)
        )
        if args.action == "attest-baseline":
            if (
                not candidate["legacy"]
                or candidate.get("direct")
                or git("rev-parse", "HEAD") != target
                or git("status", "--porcelain")
                or not green_run(target)
            ):
                raise ValueError("Independent QA of the exact clean legacy candidate is required")
            name = "release-baseline-qa"
            if not decision_record(issue, name, trusted):
                command(
                    "gh",
                    "issue",
                    "comment",
                    str(args.number),
                    "-R",
                    REPO,
                    "--body-file",
                    "-",
                    content=f"<!-- issue-flow: {name} rev={args.rev} -->\n{text}\n",
                )
            return {"status": "attested", "target": target}
        if candidate["legacy"] and not decision_record(issue, "release-baseline-qa", trusted):
            raise ValueError("Missing independent QA for historical interval")
    elif args.action != "approve" or not re.fullmatch("[a-f0-9]{32}", block):
        raise ValueError("Not an approvable suspension")
    command(
        str(FLOW),
        "approve-release",
        str(args.number),
        "-R",
        REPO,
        "--rev",
        args.rev,
        "--body-file",
        "-",
        content=text,
    )
    return {"status": "approved", "target": target, "kind": kind}


def state_file(name):
    common = Path(git("rev-parse", "--path-format=absolute", "--git-common-dir"))
    return common / "qsuite-release" / f"{name}.json"


def save(name, payload):
    path = state_file(name)
    path.parent.mkdir(mode=0o700, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=path.parent) as scratch:
        tmp = Path(scratch) / "report"
        tmp.touch(mode=0o600)
        tmp.write_text(json.dumps(payload, allow_nan=False), encoding="utf-8")
        os.replace(tmp, path)


def load(name):
    path = state_file(name)
    return json.loads(path.read_text(encoding="utf-8")) if path.is_file() else None


@contextmanager
def checkout(target):
    if not re.fullmatch(SHA, target):
        raise ValueError("Missing full deployment commit")
    with tempfile.TemporaryDirectory(prefix="qsuite-release-") as scratch:
        tree = Path(scratch) / "candidate"
        git("worktree", "add", "--detach", str(tree), target)
        try:
            yield tree
        finally:
            git("worktree", "remove", "--force", str(tree))


def snapshot_before(previous, *, allow_degraded=False):
    current = release_recovery.snapshot()
    version = current["host"].get("deploy_sha")
    if not version or version != previous:
        raise ValueError("Inconsistent deployed revision in snapshot")
    if not allow_degraded and not release_recovery.evaluate(current, current, elapsed=0)["ready"]:
        raise ValueError("Cannot establish service, worker and task baseline")
    return release_recovery.baseline(current)


def recheck(target, previous):
    candidate = plan(pinned=target, previous=previous)
    if candidate["status"] != "ready" or candidate["target"] != target:
        raise ValueError("Candidate no longer eligible")
    save(
        "staged",
        {"target": target, "before": snapshot_before(previous, allow_degraded=bool(candidate.get("auto_heal")))},
    )
    return {"status": "rechecked", "target": target}


def followup(record, now):
    before = record["before"]
    ids = [t["task_id"] for t in before["active"]]
    sample = release_recovery.snapshot(ids)
    elapsed = max(0, int(now - record["activated"]))
    report = release_recovery.evaluate(before, sample, elapsed=elapsed)
    reported = sample["host"].get("deploy_sha")
    if not reported or not record["target"].startswith(reported):
        report["ready"] = False
        report["findings"].append({"code": "deployed_version_mismatch"})
    for row in report["findings"]:
        if row["code"] == "task_restarted_from_zero" and row["task_id"] in record.get("prior_resets", []):
            row["code"] = "repeated_restart_from_zero"
    return dict(report, elapsed_secs=elapsed, target=record["target"])


def resets(report):
    return [
        row["task_id"]
        for row in report.get("findings", [])
        if row["code"] in ("task_restarted_from_zero", "repeated_restart_from_zero")
    ]


def observe(enforce=False):
    record = load("current")
    if not record:
        return {"status": "no_history"}
    state = release_runtime.deployed_state()
    if state["busy"]:
        return {"status": "busy"}
    if not record["target"].startswith(state["sha"]):
        return {"status": "untracked_version", "deployed": state["sha"]}
    if state["blocked"]:
        mode = state.get("mode", "paused")
        failures = int(state.get("failures", 2))
        image_id_matches = bool(state.get("image_id_matches", state["image_matches"]))
        if mode == "degraded" and failures == 1:
            return {
                "status": "degraded",
                "target": record["target"],
                "block_id": state["block_id"],
                "failures": 1,
                "auto_heal_allowed": True,
                "image_matches": state["image_matches"],
                "image_id_matches": image_id_matches,
            }
        return {
            "status": "paused",
            "target": record["target"],
            "block_id": state["block_id"],
            "failures": failures,
        }
    now = time.time()
    if record.get("activated") and now - record["activated"] > 3600 and state["image_matches"]:
        return {"status": "observation_complete", "target": record["target"]}
    try:
        report = followup(record, now)
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError, KeyError, TypeError):
        if enforce:
            save("latest-observation", {"target": record["target"], "status": "collection_failed"})
        raise
    if not state["image_matches"] or (not report["ready"] and report["elapsed_secs"] >= 120):
        report["severity"] = "critical"
    if enforce:
        if report["severity"] == "critical":
            next_failures = 2 if int(record.get("prior_failures", 0)) >= 1 else 1
            paused_state = release_runtime.pause_current(record["target"], failures=next_failures)
            save("latest-observation", report)
            return dict(
                report,
                status="degraded" if next_failures == 1 else "paused",
                failures=next_failures,
                auto_heal_allowed=(next_failures == 1),
                block_id=paused_state.get("block_id") if isinstance(paused_state, dict) else None,
            )
        save("latest-observation", report)
    return dict(report, status="observed")


def deploy(target):
    last = observe(enforce=True)
    if last["status"] in ("paused", "busy"):
        raise RuntimeError("Previous rollout requires attention")
    candidate = plan()
    if candidate["status"] != "ready" or target != candidate["target"]:
        raise ValueError("Expected an eligible, pinned candidate")
    allow_heal = bool(candidate.get("auto_heal"))
    prior_failures = int(candidate.get("prior_failures", 0))
    previous = candidate["deployed"]
    incident = last if (last["status"] == "degraded" or last.get("severity") == "critical") else None
    with checkout(target) as tree, release_runtime.release_lock(
        previous, target, allow_heal=allow_heal
    ) as release:
        snapshot_before(previous, allow_degraded=allow_heal)
        save("staged", {})
        release.deploy(tree, full_image=candidate["full_image"])
        staged = load("staged")
        if not staged or staged["target"] != target:
            raise RuntimeError("Deployment lacked a fresh pre-switch snapshot")
        record = dict(
            staged,
            activated=time.time(),
            prior_resets=resets(last),
            prior_failures=prior_failures,
        )
        save("current", record)
        deadline = time.monotonic() + 120
        while True:
            report = followup(record, time.time())
            save("latest-observation", report)
            if report["severity"] == "critical" or (not report["ready"] and time.monotonic() >= deadline):
                blocked = release.block("recovery") or {}
                mode = blocked.get("mode", "paused" if prior_failures >= 1 else "degraded")
                failures = int(blocked.get("failures", prior_failures + 1))
                outcome = {
                    "status": mode,
                    "failures": failures,
                    "auto_heal_allowed": (mode == "degraded"),
                    "block_id": blocked.get("block_id"),
                    "candidate": candidate,
                    "recovery": report,
                }
                if incident:
                    outcome["previous_incident"] = incident
                return outcome
            if report["ready"]:
                release.complete()
                break
            time.sleep(5)
    result = {"status": "released", "healed": allow_heal, "candidate": candidate, "recovery": report}
    if incident:
        result["previous_incident"] = incident
    try:
        result["next"] = plan()
    except (RuntimeError, ValueError, OSError, subprocess.SubprocessError):
        result["next"] = {"status": "check_failed"}
    return result


def resume(target, block_id):
    data = plan()
    if data["status"] != "resume_ready" or data["target"] != target or data["block_id"] != block_id:
        raise ValueError("Missing approval for this release suspension")
    snapshot = snapshot_before(data["deployed"], allow_degraded=not data.get("image_matches", True))
    save(
        "current",
        {
            "target": data["base"],
            "before": snapshot,
            "activated": time.time(),
            "acknowledged_block": block_id,
            "review": data["review"],
            "prior_failures": 0,
        },
    )
    cleared = release_runtime.clear_block(target, block_id)
    mode = cleared.get("mode", "ok") if isinstance(cleared, dict) else "ok"
    return {"status": "resumed", "target": target, "review": data["review"], "mode": mode}


def cli():
    parser = argparse.ArgumentParser(description="Check or execute one verified production release")
    commands = parser.add_subparsers(dest="action", required=True)
    commands.add_parser("check")
    commands.add_parser("verify-backup", help="Verify latest production SQLite backup recoverability read-only")
    verify = commands.add_parser("verify", help="Run isolated checks for an assessed main candidate")
    verify.add_argument("--target", required=True)
    verify.add_argument("--base", required=True)
    verify.add_argument("--body-file", required=True)
    verify.add_argument("--suite", choices=release_verification.SUITES, action="append", default=[])
    watch = commands.add_parser("observe")
    watch.add_argument("--enforce", action="store_true", help="Pause releases on a critical recovery failure")
    for name in ("run", "recheck", "request-review", "resume"):
        cmd = commands.add_parser(name)
        cmd.add_argument("--target", required=True)
        if name == "run":
            cmd.add_argument("--deploy", required=True, action="store_true")
        elif name == "recheck":
            cmd.add_argument("--previous", required=True)
        elif name == "resume":
            cmd.add_argument("--block-id", required=True)
        else:
            cmd.add_argument("--body-file", required=True)
    for name in ("approve", "attest-baseline"):
        cmd = commands.add_parser(name)
        cmd.add_argument("number", type=int)
        cmd.add_argument("--rev", required=True)
        cmd.add_argument("--body-file", required=True)
    args = parser.parse_args()
    actions = {
        "check": plan,
        "verify-backup": release_runtime.verify_backup,
        "verify": lambda: verify_candidate(args),
        "run": lambda: deploy(args.target),
        "observe": lambda: observe(args.enforce),
        "resume": lambda: resume(args.target, args.block_id),
        "recheck": lambda: recheck(args.target, args.previous),
        "request-review": lambda: request_review(args),
        "approve": lambda: record_decision(args),
        "attest-baseline": lambda: record_decision(args),
    }
    try:
        result = actions[args.action]()
        print(json.dumps(result, ensure_ascii=False, allow_nan=False))
        return (
            1
            if (
                result["status"] in ("version_mismatch", "blocked", "ci_failed", "verification_failed")
                or (result["status"] in ("paused", "degraded") and args.action == "run")
            )
            else 0
        )
    except (RuntimeError, ValueError, OSError, subprocess.SubprocessError, KeyError, TypeError) as error:
        detail = str(error) if type(error) in (RuntimeError, ValueError) else type(error).__name__
        print(json.dumps({"status": "blocked", "action": args.action, "reason": detail}))
        return 1


if __name__ == "__main__":
    sys.exit(cli())
