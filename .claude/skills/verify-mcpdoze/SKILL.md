---
name: verify-mcpdoze
description: Drive a real, isolated MCPDoze broker (CLI plus HTTP MCP endpoint) against mock MCP servers and capture evidence. Use to prove a change to mcpdoze works, to reproduce a broker bug, or before calling a feature done.
---

# Verify MCPDoze

Surfaces: the `mcpdoze` CLI and the broker's Streamable HTTP endpoint at
`/mcp`. `cargo test` covers the parts; this drives the built binaries the way
a user and an agent do.

A real broker may already be running on this machine, on port 7878, with the
user's servers behind it. Never aim anything at it. Use only `verify.ps1`,
which clears every `MCPDOZE_*` variable, takes a free port and keeps all
state in `local/verify/<run>/state/`. Calling `mcpdoze` directly, or any
`mcp__mcpdoze__*` tool, reaches the real broker and proves nothing.

Runs do not share state or ports, so several can run at once.

## Launch

From the repository root (PowerShell 7):

```text
pwsh -NoProfile -File .claude/skills/verify-mcpdoze/verify.ps1 launch
```

It builds `mcpdoze` and the mocks, starts the broker (`mcpdozed` on Windows,
`mcpdoze serve` elsewhere) with an empty data directory and waits for
`initialize` to answer. Ready line: `ready run=<id> url=... evidence=...`.
Keep the id; every other action takes it. Below, `verify` means
`pwsh -NoProfile -File .claude/skills/verify-mcpdoze/verify.ps1`.

## Doctor

```text
verify doctor <run>
```

Checks that the process and the port are ours, then runs `mcpdoze doctor`. A
`WARN: sources changed` line means the binary is stale: clean up and launch
again.

## Drive

```text
verify cli <run> add mock --ttl 3s -- '{mock}' --state-dir '{state}'
verify mcp <run> tools/list
verify mcp <run> tools/call '{"name":"mock__echo","arguments":{"text":"hi"}}'
verify cli <run> status
verify probe <run>
```

- `cli` passes its arguments to `mcpdoze`. It expands `{mock}` (the mock stdio
  server), `{state}` and `{evidence}`. It refuses `serve`, `autostart`,
  `import` and `hook`, which change the machine outside the run directory.
- `mcp` does `initialize`, then one request, and prints `HTTP <code> <json>`.
  Tool names are `<prefix>__<tool>`.
- `probe` sends `initialize` with a good token, no token, a wrong token, a
  foreign `Origin` and a foreign `Host`.
- Mock behaviour knobs (crash, slow start, failed start, large output) are in
  the doc comment of `crates/mcpdoze-testkit/src/bin/mock_mcp_stdio.rs`.
- Single-quote JSON and `{...}` placeholders.
- Call `verify.ps1` with `pwsh` directly. A PowerShell wrapper function that
  forwards `@args` drops the `--` before the server command.

Pick the journey from [`features/`](features/README.md).

## Evidence

`local/verify/<run>/evidence/` (gitignored):

- `transcript.log`: every `cli`, `mcp` and `probe` action with its result.
- After cleanup: `logs/` (broker log with backend start and unload lines),
  `stats/`, `debug/` if recording was on, and `config.toml`.

A proof shows the action and the state it produced: `status` before and after,
the response body, and the side effect (`{state}/launches` counts real backend
starts; read it before cleanup). A `200` alone proves nothing, because errors
also arrive as `200` with an `error` member.

The evidence holds machine paths. Never paste it into a commit, issue or pull
request without replacing them: this repository is public.

## Cleanup

```text
verify cleanup <run>
```

Stops only the process this run started (checked by id and start time), which
takes its backends with it, deletes `state/` (and the token) and keeps
`evidence/`. Run it after failed attempts too.

## Not covered

- Proven on Windows ARM64 only. The Linux and macOS launch branch is untested.
- `autostart`, `import`, `hook`, HTTP passthrough, `per-cwd` / `per-session`
  scopes, subscriptions and server-to-client requests have no journey here;
  `cargo test` is their only check.
