import json
import subprocess
import unittest
from unittest.mock import patch

if __package__:
    from . import sre_host
else:
    import sre_host


class Response:
    status = 200

    def __init__(self, body, status=200):
        self.body = json.dumps(body).encode()
        self.status = status

    def read(self, limit):
        return self.body[:limit]


class TestHost(unittest.TestCase):
    def collect(self, responses, token=None):
        conn = unittest.mock.MagicMock()
        conn.getresponse.side_effect = responses
        docker = subprocess.CompletedProcess([], 0, b'true\nfalse\n"2026-12-20T00:00:00Z"\n2\n', b"")
        with (
            patch.object(sre_host.http.client, "HTTPConnection", return_value=conn),
            patch.object(sre_host.subprocess, "run", return_value=docker),
            patch.object(sre_host.Path, "read_text", side_effect=OSError("private details")),
            patch.object(sre_host.os, "statvfs", side_effect=OSError("private details")),
            patch.object(sre_host.os, "stat", side_effect=OSError("private details")),
        ):
            result = sre_host.collect_host(token)
        return result, conn

    def test_token_and_sensitive_fields_are_excluded(self):
        demand = {
            "unassigned": 20,
            "worker_queued": 0,
            "in_flight_remaining": 0,
            "forecast_core_secs": 0,
            "memory_wait_core_secs": 0,
            "available_threads": 8,
            "work": [{"core_secs": 20, "parallelism": 4}],
            "secret": "sensitive",
        }
        result, conn = self.collect(
            [
                Response({"status": "ok"}),
                Response(
                    {
                        "nodes": [
                            {
                                "worker_id": 3,
                                "active_task_ids": [9, "secret", True],
                                "name": "sensitive",
                                "peer_addr": "sensitive",
                                "busy_threads": 2,
                                "effective_threads": 8,
                                "state": "active",
                            }
                        ]
                    }
                ),
                Response({"decision": {"demand": demand}, "provider": {"secret": "sensitive"}}),
            ],
            "secret-token",
        )
        self.assertEqual(result["scheduler"]["parallelism"], 4)
        self.assertEqual(result["workers"][0]["active_task_ids"], [9])
        self.assertTrue(result["host"]["running"])
        self.assertNotIn("sensitive", json.dumps(result))
        self.assertNotIn("secret", json.dumps(result))
        calls = conn.request.call_args_list
        self.assertEqual(
            [call.args[:2] for call in calls],
            [("GET", "/api/health"), ("GET", "/api/workers?summary=true"), ("GET", "/api/autoscaler")],
        )
        self.assertEqual(calls[0].kwargs["headers"], {})
        self.assertEqual(calls[1].kwargs["headers"], {"Authorization": "Bearer secret-token"})

    def test_probe_failure_preserves_others(self):
        result, _ = self.collect(
            [
                Response({"status": "ok"}),
                Response({"private": "sensitive"}, 401),
                Response(
                    {"decision": {"demand": {"unassigned": 0, "worker_queued": 0, "forecast_core_secs": 50}}}
                ),
            ]
        )
        self.assertTrue(result["host"]["health"])
        self.assertEqual(result["workers"], [])
        self.assertIn("workers_unavailable", result["gaps"])
        self.assertNotIn("scheduler_parallelism_unknown", result["gaps"])
        self.assertNotIn("private details", json.dumps(result))

    def test_mixed_work_does_not_imply_available_parallelism(self):
        result, _ = self.collect(
            [
                Response({"status": "ok"}),
                Response({"nodes": []}),
                Response(
                    {
                        "decision": {
                            "demand": {
                                "unassigned": 2,
                                "worker_queued": 0,
                                "in_flight_remaining": 20,
                                "forecast_core_secs": 10,
                                "work": [{"core_secs": 32, "parallelism": 40}],
                            }
                        }
                    }
                ),
            ]
        )
        self.assertIsNone(result["scheduler"]["parallelism"])
        self.assertIn("scheduler_parallelism_unknown", result["gaps"])

    def test_redirect_not_followed_and_body_bounded(self):
        huge = Response({})
        huge.body = b"x" * (2 * 1024 * 1024 + 1)
        result, conn = self.collect(
            [Response({"location": "secret"}, 302), huge, Response({"decision": {"demand": {}}})]
        )
        self.assertIsNone(result["host"]["health"])
        self.assertIn("health_unavailable", result["gaps"])
        self.assertIn("workers_unavailable", result["gaps"])
        self.assertEqual(conn.request.call_count, 3)


if __name__ == "__main__":
    unittest.main()
