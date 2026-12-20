import re

from config import CONFIG

RELEASE = CONFIG["threads"]["release"]
SRE = CONFIG["threads"]["sre"]
PROJECT = CONFIG["project"]
SHA = r"[0-9a-f]{64}"


def need(value):
    if not value:
        raise ValueError("outside release policy")


def validate(args):
    need(type(args) is list and args and all(type(a) is str for a in args))
    full = lambda s: re.fullmatch(SHA, s)
    if args in (["check"], ["observe"], ["observe", "--enforce"], ["verify-backup"]):
        return
    if len(args) == 4 and args[:3] == ["run", "--deploy", "--target"] and full(args[3]):
        return
    if (
        len(args) == 5
        and args[:2] == ["resume", "--target"]
        and full(args[2])
        and args[3] == "--block-id"
        and re.fullmatch("[a-f0-9]{32}", args[4])
    ):
        return
    if (
        len(args) == 5
        and args[:2] == ["request-review", "--target"]
        and full(args[2])
        and args[3:] == ["--body-file", "-"]
    ):
        return
    if (
        7 <= len(args) <= 15
        and args[:2] == ["verify", "--base"]
        and full(args[2])
        and args[3] == "--target"
        and full(args[4])
        and args[5:7] == ["--body-file", "-"]
    ):
        rest = args[7:]
        need(
            len(rest) % 2 == 0
            and all(x == "--suite" for x in rest[::2])
            and set(rest[1::2]) <= {"rust", "web", "guards", "reconcile"}
        )
        return
    raise ValueError("outside release policy")


def body_ok(text):
    need(isinstance(text, str) and text.strip() and len(text.encode()) <= 50000)
    need(
        not re.search(
            r"(?i)(\x00|issue-flow:|qsuite-release:|-----BEGIN .*PRIVATE KEY|gh[pousr]_[a-z0-9]{12,}|github_pat_|qs_pat_|(?:password|api[_-]?key|authorization)\s*[:=]|\b[a-f0-9]{48}\b)",
            text,
        )
    )


def active(job, marker):
    need(
        job["enabled"] is True
        and job["thread"] == RELEASE
        and job["name"] == "release"
        and job["project"] == PROJECT
        and job["pending"]
        and marker == job["pending"]["marker"]
        and re.fullmatch(r"\[heartbeat release [0-9a-f]{16}\]", marker)
    )
