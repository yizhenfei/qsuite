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

Per-role sandbox policy is permanent (the temporary 72-hour `heartbeat trial` window
has been removed):

- Dev/test roles (`rd`, optional contiguous `rd2`–`rd8`, and `qa`) run with
  `workspaceWrite`, `networkAccess=true`, and writable roots
  `[project, ~/.cache, ~/.cargo, ~/.npm]` so native builds, targeted tests, and local
  repros share `~/.cache/qsuite-agents/<role>/target`.
- Ops/release roles (`sre`, `release`) remain restricted to `workspaceWrite`,
  `networkAccess=false`, and `[project]` only.

Permission updates are read back before dispatch; failed readback prevents delivery.
External writes (remote Git push, GitHub issue transitions, and production release)
remain gated through `/usr/local/bin/qsuite-ops` and `/usr/local/bin/qsuite-release`.

Run offline tests with installed dependencies:

```sh
HEARTBEAT_CONFIG=tests/devbox.fake.json uv run --locked --offline python -m unittest discover -s tests
```

The fixture uses synthetic identifiers. Tests mock the app server and queue; they
never contact running services or use credentials.
