# MCPDoze development plan

Decisions: name `mcpdoze`; default idle TTL 10 minutes (per-server override);
accept both the 2025-11-25 stateful and 2026-07-28 stateless MCP protocols from
agents if cheap (decided at the M1 spike, otherwise stateful first); DCO
contributions; GPL-3.0-or-later.

## Architecture

**Crates.** `rmcp` (official Rust MCP SDK: types, child-process and Streamable
HTTP transports) underneath a hand-written router that works on raw JSON-RPC
(a proxy must forward unknown methods and remap ids). `tokio`, `axum`, `serde`,
`toml`/`toml_edit`, `clap`, `tracing`, `windows-sys` (Job Objects), `nix`
(process groups), `sysinfo`, `notify`, `subtle`. Spike gate in M1: if `rmcp`
cannot pass raw messages cleanly, use it for types only and hand-roll stdio
framing (newline-delimited JSON).

**Workspace.** `crates/mcpdoze-core` (config, registry, catalog, backend
{stdio, http, lifecycle, proctree}, router, auth), `crates/mcpdoze` (binary:
serve, cli, admin, autostart), `crates/mcpdoze-testkit` (mock stdio/HTTP MCP
servers), `skills/mcpdoze-migrate/`, `docs/`.

**Config** (TOML in the platform config dir; `--config` / `MCPDOZE_CONFIG`):

```toml
[broker]
bind = "127.0.0.1:7878"
token_file = "token"            # or token_env
default_idle_ttl = "10m"

[servers.example]
transport = "stdio"             # stdio | http
command = "npx"
args = ["-y", "some-mcp-server"]
env = { API_KEY = { from_env = "EXAMPLE_API_KEY" } }
scope = "shared"                # shared | per-cwd | per-session
idle_ttl = "5m"
prefix = "example"
```

The file is the source of truth and is hot-reloaded. Runtime registration goes
through an admin REST API (`/admin/v1/servers`) guarded by the same token; the
CLI is a thin client of it.

**Namespacing.** Tools are exposed as `<prefix>__<tool>`; prefixes are unique
(enforced at `add`), sanitised to `[a-z0-9_]`, total length capped at 64 with a
short hash suffix on overflow (mapping kept in the catalog).

**Tool list without spawning.** A per-server on-disk catalog (tools, prompts,
resource metadata, capabilities, fingerprint of command/args/env names/URL).
`add` probes once (spawn, list, stop). Refresh on fingerprint change, on every
spawn (background diff), on backend `list_changed`, or `mcpdoze refresh`.
A non-empty diff sends `list_changed` to stateful agent sessions. Prompts and
resources are listed/fetched through the same prefixing in v1; resource
subscriptions came in v0.2 (`SUBSCRIPTIONS.md`).

**Sessions and scopes.** Agent sessions are broker-side objects. Backend
instances are keyed by `(server, scope_key)`: `shared` (default, one instance
for everyone), `per-cwd` (key from the agent's roots, or `X-Mcpdoze-Cwd`;
expands `${cwd}` in args, covering servers launched with a directory argument),
`per-session` (stateful servers; still lazy and TTL-managed). The backend sees
one synthetic client, the broker.

**Concurrency.** One writer task and one reader task per backend. Each agent
request gets a fresh broker id; a map `backend_id -> (session, original_id,
progress_token)` is dropped on response. Progress tokens are rewritten and
routed by token. Agent `cancelled` notifications are translated; a disconnect
cancels that agent's in-flight calls. Server-to-client requests (sampling,
elicitation, roots) route to the session that owns the in-flight call, and
return "not supported" when ambiguous.

**Lifecycle** per instance: `Stopped -> Starting -> Running -> Draining ->
Stopping -> Stopped`, plus `Failed(backoff)`. An RAII guard counts in-flight
calls; the idle timer arms at zero and any new call cancels it; the TTL check and
the move to Draining are one atomic step under the instance lock, so a racing
call either keeps it Running or waits and triggers a respawn. Start timeout 60 s
(cold `npx`). Stop: close stdin, 3 s grace, then kill the tree. Crashes fail
in-flight calls and respawn lazily with exponential backoff (1 s to 60 s).

**Process trees.** Windows: spawn suspended, assign to a Job Object with
`KILL_ON_JOB_CLOSE`, resume; unload with `TerminateJobObject`; resolve `.cmd`
shims explicitly. Unix: new session/process group, `killpg` SIGTERM then
SIGKILL, `PR_SET_PDEATHSIG` on Linux. Broker exit leaves no orphans.

**Security.** Bind 127.0.0.1 by default (other binds need `--allow-remote` and a
token). Validate `Host` and `Origin` on every request (DNS rebinding). Bearer
token generated on first run into an owner-only file, constant-time compare,
never logged. Backend secrets are `{ from_env = "NAME" }` references; `add`
refuses literal secret-looking values without `--allow-literal-env`. Admin API
is loopback-only regardless of bind. Warn on group/world-readable config.

**HTTP passthrough.** One Streamable HTTP client per remote with a shared
pool; header injection from env references; SSE streamed unbuffered; reconnect
with backoff and re-initialise on upstream 404. Idle TTL means dropping the
upstream session. OAuth-flow remotes are out of scope for v1.

**CLI.** `serve`, `status` (state, process-tree RSS/private bytes, in-flight,
idle countdown, restarts), `list`, `add`, `remove`, `reload`, `stop`,
`refresh`, `logs`, `token`, `doctor`, `autostart install|remove`, `import`.

**Autostart.** User-level service: Task Scheduler logon task (Windows, no
admin), systemd user unit (Linux), LaunchAgent (macOS). A stdio-to-HTTP shim
(`mcpdoze connect`) is a v0.2 fallback for agents without HTTP MCP support.

## Milestones

| M | Deliverables | Acceptance |
|---|---|---|
| M0 | Workspace, LICENSE, SPDX headers, README, CONTRIBUTING, SECURITY, CI (fmt, clippy, test on Windows x64/ARM64, Linux, macOS; `cargo-deny`; DCO check), PII lint | CI green; lint fails on user paths/usernames |
| M1 | `rmcp` spike, config, process-tree module, testkit mock | Raw-passthrough decision recorded; 3-deep tree kill passes on Windows and Unix |
| M2 | HTTP endpoint, one stdio backend, namespacing, id remap, lazy spawn | Two clients, one backend pid |
| M3 | Lifecycle FSM, TTL, backoff, cancellation, progress | Race tests pass; never unloads with a call in flight |
| M4 | Disk catalog, probe, refresh, `list_changed`, prompts/resources | `tools/list` answered with zero backends running |
| M5 | Auth, Host/Origin checks, secret refs, admin API and CLI, memory status | Rebinding attempt rejected; token never in logs |
| M6 | HTTP passthrough | Mock remote: SSE streamed, reconnect works |
| M7 | `per-cwd` and `per-session` scopes, server-to-client routing | Elicitation reaches the right session |
| M8 | Autostart, migration skill, case study, soak, release binaries | Case-study numbers published; v0.1.0 tagged |
| M9 | Failure diagnostics: `diag` module, sanitised failure log, `mcpdoze debug`, `doctor` summary, replay through testkit; exit status in `status`; framing fixes (oversize frame, string ids); optional `call_timeout` | Every failure kind has a testkit test; canary secrets never reach the failure log or an export; with `mode = "off"` no file is created |
| M10 | Token optimisation, per-server opt-in: per-tool size report, tool allow/deny, description trimming, `default_args`, JSON minify, truncation with `mcpdoze__result_get`, field filter, read-only result cache, TOON text encoding, batch meta-tool | `stats --tools` shows bytes saved per tool; transformed results stay protocol-valid (no `outputSchema` mismatch); nothing changes for servers without an `optimize` table |
| M11 | Honest memory statistics: count live sessions (stateless clients included), report an "always resident per session" baseline, split the saving into idle unload and sharing, keep the old estimate as a lower bound | `stats` shows a positive saving for a one-session run where servers idle-unload; testkit case with stateless clients; schema stays `v: 1` compatible (new fields only) |
| M12 | Token optimisation round 2: `strip_output_schema`, automatic mode (`[optimize] auto`), per-tool `encode`, stats-driven suggestions (`mcpdoze optimize suggest`), preview of list size before and after | A server with a large `outputSchema` lists at least 40% smaller with one switch; `auto` never hides a tool or changes an `isError` result; `suggest` output applies cleanly |
| M13 | Fewer failed calls: deterministic start failures stop retrying and say why, auth failures skip backoff, actionable backoff errors, `init_timeout` per server, one transparent start retry, stale-catalog fallback for `tools/list`, safe retry of read-only calls after a crash in flight | Each failure kind seen in field stats has a testkit test; error text names the cause and the retry time; no call to a read-only tool fails because a backend was mid-restart |
| M14 | Lifecycle tuning: heavy-server idle TTL guidance and `doctor` hint, optional prewarm for slow cold starts, memory-based unload when a server exceeds a budget | `doctor` flags servers whose resident time is mostly idle tail; prewarm removes the cold-start p95 outlier in a replay |

Sequence: M0, M1, then M2 and M3 are sequential (core router and lifecycle).
After M2 interfaces freeze, M4, M5, M6, the skill and docs run in parallel.
M7 follows M3. M8 is last.

## Status

Updated from the code and git history. Note: `rmcp` is not used; the router is
hand-written (see `decisions/0001-rmcp-vs-handrolled.md`), so the Architecture
paragraph above is historical.

| M | State | Notes |
|---|---|---|
| M0 | done | Workspace, license, CI, DCO check, PII lint, cargo-deny. |
| M1 | done | Config, process-tree module, testkit mock; raw-passthrough decision recorded. |
| M2 | done | HTTP endpoint, stdio backend, namespacing, id remap, lazy spawn. |
| M3 | done | Lifecycle, idle TTL, cancellation, progress. |
| M4 | done | Disk catalog, probe, refresh, `list_changed`, prompts and resources. |
| M5 | done | Auth, Host/Origin checks, secret refs, admin API and CLI. |
| M6 | done | HTTP passthrough. |
| M7 | done | `per-cwd` / `per-session` scopes and server-to-client routing (sampling, elicitation, roots). |
| M8 | done | Autostart, migration skill (surgical rollback), hook and case study done; release workflow builds the binaries; Linux/macOS covered by CI; version 0.1.0. Open: the nightly soak run. The v0.2 items (the stateless 2026-07-28 protocol, decisions/0002; resource subscriptions, SUBSCRIPTIONS.md) are implemented on main. |
| M9 | done, except raw capture | Failure diagnostics (`diag`, `mcpdoze debug`, export and replay), the stdio call timeout and the oversize-frame, string-id and exit-status fixes. Raw frame capture is deferred and refused. See [DEBUG.md](DEBUG.md). |
| M10 | done, except deferred tools | Built: per-tool stats, tool allow/deny, description trimming, `default_args`, `minify_json`, truncation with `mcpdoze__result_get`, field filters, session cache, TOON, the batch meta-tool. Not built: deferred tool mode (3c), see [decisions/0003](decisions/0003-deferred-tools.md). See [OPTIMIZE.md](OPTIMIZE.md). |
| M11 | planned | Field data showed `saved` negative on every run. See "v0.4" below. |
| M12 | planned | Field data: `outputSchema` was over half of the largest catalog; no option strips it. See "v0.4". |
| M13 | planned | Field error causes: deterministic start failures retried, auth failures in backoff, bare backoff errors, slow cold starts. See "v0.4". |
| M14 | planned | Idle tail dominates resident time for heavy servers. See "v0.4". |


## Hardest problems

1. TTL versus incoming-call race: single lock-guarded transition, RAII guards,
   `loom`/property tests.
2. Windows tree kill through `npx` shims and ARM64 emulation: Job Object before
   resume, CI on both architectures, `doctor` check.
3. Servers that assume a single client (state leaks, server-initiated
   requests): opt-in scopes, conservative capability advertisement, published
   compatibility list.
4. Two protocol generations: terminate the protocol on both sides, pin the
   `rmcp` version, per-version conformance tests.
5. Stale catalogs (tools vary by env/cwd or change under `npx -y`): fingerprint,
   refresh on every spawn, `list_changed`, error-triggered refresh.

Other risks: `rmcp` API churn, agents ignoring `list_changed`, cold start
exceeding agent tool timeouts (`prewarm = true` option).

## v0.3: diagnostics and token optimisation

Full plan: [plans/M9-M10-plan.md](plans/M9-M10-plan.md).

**Failure diagnostics (M9).** When a brokered server fails, MCPDoze records
why in `<data dir>/debug/failures.jsonl`: the failure kind, the backend's
lifecycle state, the last frames exchanged (direction, type, size, never
content), the exit code or signal, a scrubbed stderr tail, and the shape of
the triggering request (types and sizes, compared with the tool's input
schema). Records hold no argument values, results, environment values,
header values, directories or session ids, so `mcpdoze debug export` output
can be attached to a public issue. Off by default; enabled with `[debug]
mode`, `servers.<name>.debug`, `MCPDOZE_DEBUG`, `serve --debug` or at
runtime through `/admin/v1/debug`. Raw frame capture is a separate opt-in,
local-only and time-limited. A bundle can be replayed against the testkit
mock server to reproduce the symptom. See [DEBUG.md](DEBUG.md).

**Token optimisation (M10).** A broker can reduce what reaches the agent's
context without touching servers or agents. Everything is opt-in per server
(`[servers.<name>.optimize]`, `[servers.<name>.tools.<tool>]`) and applied
at view time, so the disk catalog keeps the backend's own lists. In scope:
measuring bytes per tool, hiding tools, trimming descriptions, default
arguments for pagination, compact text encoding, truncating large results
with on-demand retrieval, field filtering, caching read-only results per
session, and a batch tool (all built except deferred tools). Out of scope: server-side computation,
summarising with a model, and pruning or de-duplicating the agent's own
context; MCPDoze reports duplicate calls and large tools instead. Results
with `isError` are never changed, and a tool whose structured output is
changed is listed without its `outputSchema`. See [OPTIMIZE.md](OPTIMIZE.md).

Sequence: M9 first (it also fixes hangs on oversize frames and string ids),
then M10 in phases A0 (measure) to A4 (batch); deferred tools (A8) wait on ADR 0003.

## v0.4: field findings (M11 to M14)

Source: the statistics logs of v0.3.0 on two Windows machines (one ARM64, one
x64): about 10,400 events over 30 days on one, 1,600 events over 16 hours on
the other, with three to six servers each. Every item below is a fix the
broker needs; none depends on user configuration.

**M11: the memory statistic is wrong.**
- `est_direct_mb` multiplies one instance's private memory by the sessions
  that called the server in the last sample window (`stats.rs`). Stateless
  2026-07-28 clients share one synthetic session (`STATELESS_SESSION`), so the
  estimate is at most one copy per server and the broker's own overhead makes
  `saved_mb` negative on every run (reported "saved" was negative on both
  machines, while the raw samples show the servers resident for about 3% of
  the time).
- Sessions that hold a direct server idle for their whole life are not
  counted at all, but that is the cost MCPDoze removes.
- Fix: (1) count live sessions, using a client identity for stateless
  clients (connection or client info, never content) with a documented
  fallback; (2) add a baseline "N sessions keep every configured server
  resident for the broker's uptime" using the measured per-server private
  memory; (3) report two savings: idle unload (baseline minus actual with one
  session) and sharing (extra sessions); (4) keep the old window estimate as
  `lower_bound_mb`; (5) say "estimate" and show the assumptions in `stats`.

**M12: tool lists are the largest token cost.**
- Catalogs ranged from 10 KB to 300 KB (about 2.5k to 76k estimated tokens).
  In the largest, `outputSchema` was 53% of the bytes and no setting removes
  it (only the filtered-result path drops it). Add `strip_output_schema`
  (view time; results keep `structuredContent`; clients that require a schema
  for validation are the caveat, documented).
- Add `[optimize] auto = "safe"`: for servers with no `optimize` table,
  apply description trimming, `minify_json`, a default `max_result_bytes`
  and, when a catalog exceeds a size threshold, `strip_output_schema`. Never
  hides tools, never touches `isError`, never uses `encode` or the cache.
  Per-server tables always override it. `auto = "off"` is the default until a
  release has proven it.
- Per-tool `encode` and `keep`/`drop` are already per tool; make `encode`
  per-tool too (large uniform lists gain, verbatim-fed tools must not).
- `mcpdoze optimize suggest`: read the stats log and the catalogs, print a
  config snippet (trim, truncate, per-tool encode) for the heaviest tools and
  lists, with the projected saving; `--apply` writes it with a backup.
- `mcpdoze optimize preview`: list sizes before and after the current
  configuration, per server.
- Observed result sizes: single list calls up to about 290 KB; one read tool
  was 95% of one server's traffic at 2.5 to 3 KB per call (many small calls:
  a `batch` or a `default_args` fields filter helps more than truncation).

**M13: failed calls.** Field causes and the fix for each:
- Deterministic start failures (module not found, command missing) were
  restarted 3 to 5 times and then every call was `backoff_rejected`. Detect a
  repeat of the same exit within a few seconds and the same stderr signature,
  classify it `config_error`, stop growing the backoff, and put the one
  telling stderr line in the error returned to the agent.
- An authentication failure for a backend (`http_auth`) put the server into
  backoff, so the retry after the user fixed the credential was refused.
  Authentication failures should not enter exponential backoff, and the
  next call should retry at once.
- `backoff_rejected` carries no cause. The JSON-RPC error text must name the
  last failure kind, a scrubbed one-line cause and the seconds until the next
  attempt; `status` shows the same.
- Slow cold starts (an initialise answered after the start timeout, a first
  `tools/list` at 30 s) failed the call. Add `init_timeout` per server, one
  transparent restart of a backend that fails its first start, and serve
  `tools/list` from the disk catalog when the live list times out.
- A crash while a read-only call was in flight failed the call. Retry
  `readOnlyHint` tools once on a fresh instance; never retry other tools.
- Tool results with `isError` and no JSON-RPC code (for example "not logged
  in") are counted as errors with no cause. Record a coarse `error_class`
  (auth, not found, rate limit, timeout, other) from the first line of the
  error text without storing the text.

**M14: resident time is mostly idle tail.** A heavy Node server was resident
for about 17 minutes per spawn while the 10 minute default TTL made most of
that idle time. Add guidance and a `doctor` hint (resident minutes against
call minutes per server), a `prewarm` option for slow-starting servers used
at a known time, and an optional memory budget that unloads the largest idle
server first.

Sequence: M11 and M13 first (they correct what the numbers say and remove
failures), then M12, then M14. Each ships with testkit coverage; the stats
schema stays `v: 1` with additive fields.

## Migration skill (`skills/mcpdoze-migrate`)

```text
SKILL.md
scripts/discover.(ps1|sh)    # locate configs, emit JSON inventory
scripts/migrate.(ps1|sh)     # thin wrappers over `mcpdoze import`
references/agents.md         # config locations and formats per agent
references/rollback.md
```

Logic lives in the binary (`mcpdoze import <agent> --dry-run`) so the
skill stays thin and testable. Steps: check the broker is installed and running;
discover user, project and local MCP configs; show a dry-run plan (transport,
prefix, scope, env var names only); confirm; back up every touched file and
write a manifest; register each server with `mcpdoze add`; remove the
originals and add the single broker entry; verify with a test call; offer
rollback (`mcpdoze import --rollback <manifest>`). The skill warns that tool
names gain a prefix and offers to rewrite permission allowlists. Literal secrets
are listed by name for the user to relocate, never echoed or moved silently.
Adapters: Claude Code first, then Codex, OpenCode, Cursor/VS Code.

## Case study (acceptance for v0.1)

Two agent sessions open, each running its own copies of a Node-based MCP server
(started through `npx`, about 75 MB private memory per node process plus shell
wrappers) and a small Rust MCP server. With MCPDoze: both sessions attach to
one broker; exactly one instance of each backend runs; after the idle TTL the
count is zero; a script reports private memory before, during and after.

## Testing

Testkit mock stdio server with scriptable behaviour (delays, crashes,
`list_changed`, sampling requests, grandchild processes, stdout garbage). Unit
and property tests for the id map and state machine. Integration: two clients,
one pid; TTL to zero; no unload mid-call; crash backoff. Tree-kill tests on all
CI targets. Nightly soak of 1,000 spawn/unload cycles asserting no handle or
memory growth in the broker.
