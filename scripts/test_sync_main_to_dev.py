"""Offline unit tests for scripts/sync-main-to-dev.py."""

from __future__ import annotations

import http.server
import importlib.util
import json
import os
import subprocess
import sys
import threading
import unittest
from pathlib import Path
from typing import Any

SCRIPT = Path(__file__).with_name("sync-main-to-dev.py").resolve()


def _load_module() -> Any:
    spec = importlib.util.spec_from_file_location("sync_main_to_dev", SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


SYNC = _load_module()


class _FakeGitHubServer:
    def __init__(self, handler_fn: Any) -> None:
        self.calls: list[tuple[str, str, Any]] = []
        parent = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def _dispatch(self, method: str) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(length).decode("utf-8") if length else ""
                body = json.loads(raw) if raw else None
                parent.calls.append((method, self.path, body))
                status, resp = handler_fn(method, self.path, body)
                if isinstance(resp, bytes):
                    encoded = resp
                    ctype = "text/plain"
                elif resp is not None:
                    encoded = json.dumps(resp).encode("utf-8")
                    ctype = "application/json"
                else:
                    encoded = b""
                    ctype = "application/json"
                self.send_response(status)
                self.send_header("Content-Type", ctype)
                self.send_header("Content-Length", str(len(encoded)))
                self.end_headers()
                if encoded:
                    self.wfile.write(encoded)

            def do_GET(self) -> None:  # noqa: N802
                self._dispatch("GET")

            def do_POST(self) -> None:  # noqa: N802
                self._dispatch("POST")

            def do_PATCH(self) -> None:  # noqa: N802
                self._dispatch("PATCH")

            def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
                del format, args

        self._server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.base_url = f"http://127.0.0.1:{self._server.server_port}"
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)

    def __enter__(self) -> _FakeGitHubServer:
        self._thread.start()
        return self

    def __exit__(self, *exc: Any) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=5)


class SyncMainToDevTest(unittest.TestCase):
    def _run_cli(self, base_url: str) -> subprocess.CompletedProcess[str]:
        env = dict(os.environ)
        env["GH_TOKEN"] = "test-token"
        env["GITHUB_REPOSITORY"] = "owner/qsuite"
        env["GITHUB_API_URL"] = base_url
        return subprocess.run(
            [sys.executable, str(SCRIPT)],
            capture_output=True,
            text=True,
            env=env,
            check=False,
            timeout=15,
        )

    def test_api_403_and_503_fail_closed_across_endpoints(self) -> None:
        for code in (403, 503):
            for fail_path in (
                "/repos/owner/qsuite/branches/dev",
                "/repos/owner/qsuite/compare/dev...main",
                "/repos/owner/qsuite/git/ref/heads/chore/sync-main-to-dev",
            ):
                with self.subTest(code=code, fail_path=fail_path):
                    def handle(method: str, path: str, body: Any, _c: int = code, _fp: str = fail_path) -> tuple[int, Any]:
                        del method, body
                        if path == _fp:
                            return _c, {"message": f"simulated HTTP {_c}"}
                        if path == "/repos/owner/qsuite/branches/dev":
                            return 200, {"name": "dev"}
                        if path == "/repos/owner/qsuite/compare/dev...main":
                            return 200, {
                                "status": "ahead",
                                "ahead_by": 1,
                                "behind_by": 0,
                                "files": [{"filename": "crates/a.rs"}],
                                "commits": [{"sha": "a" * 64, "commit": {"message": "hotfix"}}],
                            }
                        return 500, {"message": f"unexpected {path}"}

                    with _FakeGitHubServer(handle) as srv:
                        proc = self._run_cli(srv.base_url)
                        self.assertNotEqual(proc.returncode, 0, proc.stdout)
                        self.assertIn(f"HTTP {code}", proc.stderr)
                        self.assertTrue(
                            all(m == "GET" for m, _, _ in srv.calls),
                            f"unexpected mutation on error: {srv.calls}",
                        )

    def test_malformed_json_schema_missing_fields_or_wrong_types_fail_closed(self) -> None:
        bad_compare_cases: list[tuple[str, Any]] = [
            ("missing_ahead_by", {"status": "identical", "behind_by": 0, "files": [], "commits": []}),
            ("bool_ahead_by", {"status": "identical", "ahead_by": False, "behind_by": 0, "files": [], "commits": []}),
            ("str_ahead_by", {"status": "identical", "ahead_by": "0", "behind_by": 0, "files": [], "commits": []}),
            ("missing_status", {"ahead_by": 0, "behind_by": 0, "files": [], "commits": []}),
            ("null_files", {"status": "ahead", "ahead_by": 1, "behind_by": 0, "files": None, "commits": [{"sha": "a" * 64, "commit": {"message": "m"}}]}),
            ("missing_files", {"status": "ahead", "ahead_by": 1, "behind_by": 0, "commits": [{"sha": "a" * 64, "commit": {"message": "m"}}]}),
            ("str_files", {"status": "ahead", "ahead_by": 1, "behind_by": 0, "files": "crates/a.rs", "commits": [{"sha": "a" * 64, "commit": {"message": "m"}}]}),
            ("inconsistent_status_ahead_zero", {"status": "ahead", "ahead_by": 0, "behind_by": 0, "files": [], "commits": []}),
            ("ahead_with_empty_commits", {"status": "ahead", "ahead_by": 1, "behind_by": 0, "files": [], "commits": []}),
            ("top_level_list", [{"ahead_by": 0}]),
        ]
        for label, bad_compare in bad_compare_cases:
            with self.subTest(case=label):
                def handle(method: str, path: str, body: Any, _cmp: Any = bad_compare) -> tuple[int, Any]:
                    del method, body
                    if path == "/repos/owner/qsuite/branches/dev":
                        return 200, {"name": "dev"}
                    if path == "/repos/owner/qsuite/compare/dev...main":
                        return 200, _cmp
                    return 500, {"message": f"unexpected {path}"}

                with _FakeGitHubServer(handle) as srv:
                    proc = self._run_cli(srv.base_url)
                    self.assertNotEqual(proc.returncode, 0, f"{label} unexpectedly succeeded: {proc.stdout}")
                    self.assertIn("ERROR:", proc.stderr)
                    self.assertEqual([m for m, _, _ in srv.calls], ["GET", "GET"])

        # Non-JSON 404 (e.g. proxy error page) on target branch must fail closed, not skip.
        def handle_html_404(method: str, path: str, body: Any) -> tuple[int, Any]:
            del method, body
            if path == "/repos/owner/qsuite/branches/dev":
                return 404, b"<html>404 Not Found from proxy</html>"
            return 500, {"message": f"unexpected {path}"}

        with _FakeGitHubServer(handle_html_404) as srv:
            proc = self._run_cli(srv.base_url)
            self.assertNotEqual(proc.returncode, 0)
            self.assertIn("404 without a GitHub JSON error object", proc.stderr)

        # Missing status or bool behind_by on ancestry compare must fail closed (exit 1, no PATCH).
        old_sha = "1" * 64
        new_sha = "2" * 64
        for label, bad_anc in (
            ("missing_status", {"ahead_by": 1, "behind_by": 0}),
            ("bool_behind_by", {"status": "ahead", "ahead_by": 1, "behind_by": False}),
        ):
            with self.subTest(ancestry_case=label):
                def handle_anc(method: str, path: str, body: Any, _anc: Any = bad_anc) -> tuple[int, Any]:
                    del method, body
                    if path == "/repos/owner/qsuite/branches/dev":
                        return 200, {"name": "dev"}
                    if path == "/repos/owner/qsuite/compare/dev...main":
                        return 200, {
                            "status": "ahead",
                            "ahead_by": 1,
                            "behind_by": 0,
                            "files": [{"filename": "crates/x.rs"}],
                            "commits": [{"sha": new_sha, "commit": {"message": "hotfix"}}],
                        }
                    if path == "/repos/owner/qsuite/git/ref/heads/chore/sync-main-to-dev":
                        return 200, {"object": {"sha": old_sha}}
                    if path == f"/repos/owner/qsuite/compare/{old_sha}...{new_sha}":
                        return 200, _anc
                    return 500, {"message": f"unexpected {path}"}

                with _FakeGitHubServer(handle_anc) as srv:
                    proc = self._run_cli(srv.base_url)
                    self.assertEqual(proc.returncode, 1, proc.stdout + proc.stderr)
                    self.assertTrue(all(m == "GET" for m, _, _ in srv.calls))

    def test_ahead_zero_and_empty_files_exit_quietly_zero(self) -> None:
        for compare_body in (
            {"status": "identical", "ahead_by": 0, "behind_by": 0, "files": [], "commits": []},
            {
                "status": "ahead",
                "ahead_by": 1,
                "behind_by": 0,
                "files": [],
                "commits": [{"sha": "b" * 64, "commit": {"message": "Merge dev into main"}}],
            },
        ):
            with self.subTest(ahead_by=compare_body["ahead_by"]):
                def handle(method: str, path: str, body: Any, _cmp: dict[str, Any] = compare_body) -> tuple[int, Any]:
                    del method, body
                    if path == "/repos/owner/qsuite/branches/dev":
                        return 200, {"name": "dev"}
                    if path == "/repos/owner/qsuite/compare/dev...main":
                        return 200, _cmp
                    return 500, {"message": f"unexpected {path}"}

                with _FakeGitHubServer(handle) as srv:
                    proc = self._run_cli(srv.base_url)
                    self.assertEqual(proc.returncode, 0, proc.stderr)
                    self.assertIn("exiting quietly", proc.stdout)
                    self.assertEqual([m for m, _, _ in srv.calls], ["GET", "GET"])

    def test_fast_forward_update_never_forces_and_updates_existing_pr(self) -> None:
        old_sha = "1" * 64
        new_sha = "2" * 64

        def handle(method: str, path: str, body: Any) -> tuple[int, Any]:
            if method == "GET" and path == "/repos/owner/qsuite/branches/dev":
                return 200, {"name": "dev"}
            if method == "GET" and path == "/repos/owner/qsuite/compare/dev...main":
                return 200, {
                    "status": "ahead",
                    "ahead_by": 1,
                    "behind_by": 0,
                    "files": [{"filename": "crates/x.rs"}],
                    "commits": [{"sha": new_sha, "commit": {"message": "fix: hotfix"}}],
                }
            if method == "GET" and path == "/repos/owner/qsuite/git/ref/heads/chore/sync-main-to-dev":
                return 200, {"object": {"sha": old_sha}}
            if method == "GET" and path == f"/repos/owner/qsuite/compare/{old_sha}...{new_sha}":
                return 200, {"status": "ahead", "ahead_by": 1, "behind_by": 0}
            if method == "PATCH" and path == "/repos/owner/qsuite/git/refs/heads/chore/sync-main-to-dev":
                return 200, {"object": {"sha": body["sha"]}}
            if method == "GET" and path.startswith("/repos/owner/qsuite/pulls?"):
                return 200, [{"number": 99}]
            if method == "PATCH" and path == "/repos/owner/qsuite/pulls/99":
                return 200, {"number": 99, "html_url": "https://example.test/pull/99"}
            return 500, {"message": f"unexpected {method} {path}"}

        with _FakeGitHubServer(handle) as srv:
            proc = self._run_cli(srv.base_url)
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertIn("Updated existing sync PR #99", proc.stdout)
            ref_patches = [
                body
                for m, p, body in srv.calls
                if m == "PATCH" and p == "/repos/owner/qsuite/git/refs/heads/chore/sync-main-to-dev"
            ]
            self.assertEqual(ref_patches, [{"sha": new_sha, "force": False}])

    def test_diverged_manual_commit_refuses_force_push_and_comments_on_pr(self) -> None:
        manual_sha = "a" * 64
        main_sha = "b" * 64

        def handle(method: str, path: str, body: Any) -> tuple[int, Any]:
            del body
            if method == "GET" and path == "/repos/owner/qsuite/branches/dev":
                return 200, {"name": "dev"}
            if method == "GET" and path == "/repos/owner/qsuite/compare/dev...main":
                return 200, {
                    "status": "ahead",
                    "ahead_by": 2,
                    "behind_by": 0,
                    "files": [{"filename": "crates/x.rs"}],
                    "commits": [{"sha": main_sha, "commit": {"message": "fix: hotfix 2"}}],
                }
            if method == "GET" and path == "/repos/owner/qsuite/git/ref/heads/chore/sync-main-to-dev":
                return 200, {"object": {"sha": manual_sha}}
            if method == "GET" and path == f"/repos/owner/qsuite/compare/{manual_sha}...{main_sha}":
                return 200, {"status": "diverged", "ahead_by": 1, "behind_by": 1}
            if method == "GET" and path.startswith("/repos/owner/qsuite/pulls?"):
                return 200, [{"number": 77}]
            if method == "GET" and path == "/repos/owner/qsuite/issues/77/comments":
                return 200, []
            if method == "POST" and path == "/repos/owner/qsuite/issues/77/comments":
                return 201, {"id": 501}
            return 500, {"message": f"unexpected {method} {path}"}

        with _FakeGitHubServer(handle) as srv:
            proc = self._run_cli(srv.base_url)
            self.assertEqual(proc.returncode, 2, proc.stdout + proc.stderr)
            self.assertIn("Refusing to force-push", proc.stderr)
            ref_mutations = [
                (m, p)
                for m, p, _ in srv.calls
                if m in ("POST", "PATCH") and "/git/ref" in p
            ]
            self.assertEqual(ref_mutations, [], f"must never overwrite diverged branch: {ref_mutations}")
            posted = [
                body
                for m, p, body in srv.calls
                if m == "POST" and p == "/repos/owner/qsuite/issues/77/comments"
            ]
            self.assertEqual(len(posted), 1)
            self.assertIn(SYNC.DIVERGED_COMMENT_MARKER, posted[0]["body"])
            self.assertIn("refused", posted[0]["body"].lower())

    def test_creates_branch_and_pr_when_sync_branch_missing_404(self) -> None:
        main_sha = "c" * 64

        def handle(method: str, path: str, body: Any) -> tuple[int, Any]:
            if method == "GET" and path == "/repos/owner/qsuite/branches/dev":
                return 200, {"name": "dev"}
            if method == "GET" and path == "/repos/owner/qsuite/compare/dev...main":
                return 200, {
                    "status": "ahead",
                    "ahead_by": 1,
                    "behind_by": 0,
                    "files": [{"filename": "crates/y.rs"}],
                    "commits": [{"sha": main_sha, "commit": {"message": "hotfix"}}],
                }
            if method == "GET" and path == "/repos/owner/qsuite/git/ref/heads/chore/sync-main-to-dev":
                return 404, {"message": "Not Found"}
            if method == "POST" and path == "/repos/owner/qsuite/git/refs":
                return 201, {"ref": body["ref"], "object": {"sha": body["sha"]}}
            if method == "GET" and path.startswith("/repos/owner/qsuite/pulls?"):
                return 200, []
            if method == "POST" and path == "/repos/owner/qsuite/pulls":
                return 201, {"number": 101, "html_url": "https://example.test/pull/101"}
            return 500, {"message": f"unexpected {method} {path}"}

        with _FakeGitHubServer(handle) as srv:
            proc = self._run_cli(srv.base_url)
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertIn("Created sync PR: https://example.test/pull/101", proc.stdout)


if __name__ == "__main__":
    unittest.main()
