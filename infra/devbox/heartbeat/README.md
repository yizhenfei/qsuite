# Heartbeat runtime

Install with the DevBox installer. The runtime reads generated `devbox.json` beside
`heartbeat.py`. It requires an absolute `project`, distinct UUIDs in `threads`
(`rd`, optional contiguous `rd2`–`rd8`, `qa`, `sre`, `release`, `alerts`),
`interval_seconds`, and `approval_timeout_seconds`. Missing or invalid configuration
stops startup.

Jobs and rotated event records live in `~/.local/state/heartbeat`; prompts live in
`~/.config/heartbeat`. Role environment mappings are installed beside the runtime
under `env/`. Python 3.13+ and the locked websockets dependency are required.

`heartbeat list`, `status ROLE`, `logs ROLE`, and `alerts --history` inspect state.
`pause ROLE` and `resume ROLE` control scheduling. Pending deliveries are persisted
before queue submission and never automatically retried when delivery is ambiguous.

Per-role sandbox policy is permanent:

- Dev/test roles (`rd`, optional contiguous `rd2`–`rd8`, and `qa`) run with
  `dangerFullAccess` and `approvalPolicy="never"` so agents invoke native `git`, `gh`,
  `scripts/gh-issue-flow.sh`, and build/test tools directly using per-role
  `~/.cache/qsuite-agents/<role>/target` and shared `~/.cache/sccache`.
- `sre` runs with `workspaceWrite`, `networkAccess=true`, `[project]` only,
  `approvalPolicy="on-request"`, and `approvalsReviewer="auto_review"`; production reads
  remain gated through `/usr/local/bin/qsuite-ops`.
- `release` runs with `workspaceWrite`, `networkAccess=false`, `[project]` only,
  `approvalPolicy="on-request"`, and `approvalsReviewer="auto_review"`; production
  deployments remain gated through `/usr/local/bin/qsuite-release`.

Permission updates are read back before dispatch; failed readback prevents delivery.

Run offline tests with installed dependencies:

```sh
HEARTBEAT_CONFIG=tests/devbox.fake.json uv run --locked --offline python -m unittest discover -s tests
```

The fixture uses synthetic identifiers. Tests mock the app server and queue; they
never contact running services or use credentials.
