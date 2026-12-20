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

Network trial commands are explicit:

- `heartbeat trial start --hours 72` starts a bounded window (1–72 hours).
- `heartbeat trial status` shows the fixed deadline and role application state.
- `heartbeat trial revoke` persists early revocation and attempts restoration.
- `heartbeat trial stats` shows aggregate tool categories and denial counts.

Installation grants no trial. The heartbeat tick retries restoration when the
server is unavailable. Restarting does not extend the deadline. Permission updates
are read back before dispatch; failed readback prevents delivery. Revocation affects
subsequent tool execution once the app server accepts the update; it does not stop
already running external processes. Statistics store category counts and stream
offsets, without command text or output.

Run offline tests with installed dependencies:

```sh
HEARTBEAT_CONFIG=tests/devbox.fake.json uv run --locked --offline python -m unittest discover -s tests
```

The fixture uses synthetic identifiers. Tests mock the app server and queue; they
never contact running services or use credentials.
