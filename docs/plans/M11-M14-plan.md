# M11 to M14 plan: honest memory statistics, optimisation round 2, fewer failed calls, lifecycle tuning

Status: planned (v0.4). Requirements source: `docs/DEVELOPMENT_PLAN.md`, "v0.4: field findings (M11 to M14)".
All paths are relative to the repository root; `core/` is short for `crates/mcpdoze-core/src/`,
`cli/` for `crates/mcpdoze/src/`, `kit/` for `crates/mcpdoze-testkit/`.

## 1. Summary

- **M11.** The sampler counts live clients (stored sessions plus stateless clients keyed by a salted
  in-memory hash), adds a baseline ("every live client keeps every configured local server resident"),
  and splits the saving into idle unload and sharing. The old estimate stays as `lower_bound_mb`.
- **M12.** `strip_output_schema`, per-tool `encode`, a global `[optimize] auto = "safe"` (default
  `off`), `mcpdoze optimize preview` and `mcpdoze optimize suggest [--apply]`.
- **M13.** Start failures get a class. Deterministic ones become `config_error` (fixed re-check, cause
  in the error text), auth failures never back off, every refusal names kind, cause and retry time,
  per-server `start_timeout`, one transparent start retry, a stale catalog answers `tools/list`,
  read-only tool calls are retried once after a crash in flight, `isError` results get `error_class`.
- **M14.** `doctor` idle-tail and cold-start hints from new summary fields, `prewarm`, `mcpdoze start`,
  a global memory budget and a per-server memory limit.

**Order:** contracts (stats schema, config keys, mock knobs), then M11 and M13, then M12, then M14.
13 work packages in 5 waves (section 7).

**Backward compatibility.** No existing config key changes meaning. M11, M12 and M14 change nothing
unless a new key is set (`auto` defaults to `off`). M13 is on by default because the requirement says
the fixes must not depend on user configuration; the visible changes are listed in 5.7. The statistics
log has no version bump: fields are only added, old fields keep their formula.

## 2. Facts found while tracing the code

1. `[broker] start_timeout` (default 60 s) is the only start timeout; `ServerConfig` has none
   (`core/config/mod.rs:167`, `core/admin/mod.rs:206`). The requirement's `init_timeout` is therefore a
   per-server override of an existing key and is named `start_timeout` (alias `init_timeout`), see 5.1.
2. Every start failure takes one path: `run_start` returns `Err(String)`, `failures += 1`,
   `State::Failed { until, error }` (`core/backend/lifecycle.rs:732-748`). An HTTP 401/403 from
   `HttpConn::initialize` is such a string, which is why auth failures back off.
3. `acquire` answers a call in backoff with `"{error}; retry in {} ms"` (`lifecycle.rs:564`);
   `classify_fail` (`core/router/usage.rs:110`) detects `backoff_rejected` by the substring
   `"; retry in "`. The new texts keep that substring.
4. A crash sets `Failed` with `backoff(1)` = 1 s (`lifecycle.rs:873-885`), so a retry straight after a
   crash would be refused. M13 needs a zero first-crash backoff (5.4).
5. `catalog_entries` (`core/router/lists.rs:512-561`) serves only an entry whose fingerprint matches
   (`valid_entry`). With no valid entry it lists live under `refresh_lock` and drops the server from
   the list on failure. A stored entry with another fingerprint is ignored even then.
6. Stateless requests get `router.ephemeral_session(version)` (`core/http/mod.rs:347`) with no client
   identity. `ConnectInfo<SocketAddr>` and the request headers are available at that point.
7. Result truncation and the result cache are skipped for ephemeral sessions
   (`core/router/forward.rs:340,370`). `auto` therefore gives stateless clients list trimming and
   minify only. The field clients were stateless; say so in `docs/OPTIMIZE.md`.
8. `CallEvent.session` is `#[serde(skip)]` (`core/stats.rs:234`): the client key never reaches disk.
9. `ServerPolicy::view_tool` (`core/router/optimize/view.rs:24`) removes `outputSchema` only for
   field-filtered tools; `tool_hints` reads the raw catalog and must keep doing so.

**Not verified** (the implementer must check): the scrubber entry point usable with debug `off`
(`core/diag/redact.rs`, `Scrubber::stderr_line`); whether `core/admin/persist.rs` edits TOML in place
(needed by `suggest --apply`); whether any test asserts the exact old backoff text; whether
`StdioConn::begin` can fail after the line was written; the field `init_timeout` at 30 to 38 s against
the 60 s default (a lower configured value is assumed).

## 3. M11: honest memory statistics

### 3.1 Client identity

- New `core/router/clients.rs`: `ClientTable` (key -> last seen `Instant`), capped at 4096 keys.
- Key of a stateless request: `stats::client_key(salt, peer_ip, user_agent)`, SHA-256 over a per-run
  random salt (memory only), truncated to `u64`, never 0. `X-Forwarded-For` is ignored.
- **Documented fallback:** two identical agents on one host (same address, same `User-Agent`) count as
  one client; a request with neither peer address nor `User-Agent` uses `STATELESS_SESSION` (0), the
  old behaviour. The count is a lower bound, so the saving is never overstated.
- A stateless client is live for `[broker] session_idle_timeout` (30 min) after its last request, the
  same ageing as stored sessions. No new config key.
- `Router::ephemeral_session_for(version, client_key)` replaces the call in `http/mod.rs`;
  `ephemeral_session(version)` stays and passes 0. `Session::client_key() -> Option<u64>`.
  `record_call_with` uses it instead of the constant, which also fixes the `dup` metric and the old
  window estimate for stateless clients.
- Nothing about the identity is written: only counts reach the log.

### 3.2 Sample maths

Per configured, enabled, local (stdio) server `s`: `per_s` = last measured private MB of one instance
(0 while unmeasured), `k_s` = running instances, `held_s` = measured private MB now, `N` = live
clients (`clients`, may be 0).

```text
direct_s   = N * per_s
sharing_s  = per_s * max(N - max(k_s, 1), 0)      shared and per-cwd scope; 0 for per-session
idle_s     = direct_s - held_s - sharing_s
baseline_mb      = sum(direct_s)
saved_sharing_mb = sum(sharing_s)
saved_idle_mb    = sum(idle_s) - broker_private_mb
saved_total_mb   = baseline_mb - actual_mb         (= saved_idle_mb + saved_sharing_mb)
lower_bound_mb   = est_direct_mb                   (old window estimate, unchanged formula)
```

- The broker's own memory is charged to the idle part, so one session with everything warm is honestly
  negative and one session with servers unloaded is positive (the acceptance case).
- HTTP servers and disabled servers contribute 0. A server never measured in this run contributes 0
  and is counted in `unmeasured`.
- Seeding: at start the writer reads `per_instance_mb` from the newest sample of the current log file
  so a restart does not zero the baseline (cut line item 6).

### 3.3 New fields (all additive, `#[serde(default)]`)

| Where | JSON name | Type | Meaning |
|---|---|---|---|
| `sample` | `clients` | int | stored sessions plus live stateless clients |
| `sample` | `stateless_clients` | int | the stateless part |
| `sample` | `baseline_mb`, `saved_idle_mb`, `saved_sharing_mb`, `saved_total_mb`, `lower_bound_mb` | number | see 3.2 |
| `sample` | `unmeasured` | int | configured local servers without a measurement |
| `sample.servers[]` | `per_instance_mb`, `baseline_mb` | number | per server |
| `summary.memory` | `samples_with_baseline`, `avg_clients`, `avg_baseline_mb`, `avg_saved_idle_mb`, `avg_saved_sharing_mb`, `avg_saved_total_mb`, `mb_hours_saved_total`, `avg_lower_bound_mb`, `max_unmeasured`, `resident_share` | number | averages over samples that carry the new fields; `resident_share` = time with a backend running over total time |
| `summary.servers[]` | `resident_s`, `call_minutes`, `idle_tail_share`, `avg_private_mb`, `gap_p90_s`, `suggested_idle_ttl_s`, `cold_p95_ms`, `startup_p95_ms` | number | M14 input (6.1) |
| `summary.servers[]` | `error_classes`, `retried` | map, int | M13 (5.6, 5.5) |
| `call` | `error_class`, `retried` | string, bool | M13; absent when not set |
| `spawn` | `prewarm` | bool | M14; absent when false |
| `unload.reason` | `memory` | string value | M14 |
| `call.fail` | `config_error`, `http_auth` | string values | M13 |

`est_direct_mb`, `saved_mb`, `avg_saved_mb` and `mb_hours_saved` keep their old formula and are
documented as the lower-bound method. `SampleInput` gains `clients`, `stateless_clients` and
`configured: Vec<ConfiguredServer { name, scope, local }>`.

### 3.4 CLI

`mcpdoze stats` replaces its memory lines with (labels fixed, used by tests):

```text
memory (estimate)
  live sessions (avg)            2.0  (stateless clients counted by address and user agent)
  baseline, direct servers     812.0 MB  sessions x every configured local server, always resident
  actual, broker + backends     41.3 MB
  saved by idle unload         364.7 MB
  saved by sharing             406.0 MB
  saved total                  770.7 MB  (1234.5 MB-hours)
  lower bound (calling sessions only)  -12.1 MB
  backends resident              3% of the time; 0 servers not yet measured
```

No new flags. `GET /admin/v1/stats` returns the same summary struct.

### 3.5 Edge cases

- `N = 0`: baseline 0, total negative by the broker's size. Correct: nothing direct would run.
- Mixed logs: averages use only samples with the new fields; `samples_with_baseline = 0` prints
  "no baseline samples in this period" and the lower-bound line.
- An instance outliving its client (`N < k_s`) gives a negative `idle_s`. Do not clamp.
- `ClientTable` full: new keys are not added (count stays a lower bound).

## 4. M12: token optimisation round 2

### 4.1 Config

```toml
[optimize]                              # new top-level table, deny_unknown_fields
auto = "off"                            # off | safe
auto_description_max_chars = 300        # u32, >= 40
auto_max_result_bytes = 65536           # u64; 0 = no truncation, else >= 512
auto_strip_output_schema_bytes = 32768  # u64; strip when the raw tool list is larger; 0 = never

[servers.example.optimize]
strip_output_schema = false             # new, bool

[servers.example.tools.list_items]
encode = "toon"                         # new, optional: none | toon; overrides optimize.encode
```

- `Config.optimize: GlobalOptimizeConfig` (in `core/config/optimize.rs`), `AutoMode { Off, Safe }`.
- `optimize_changed` and `changed_servers` include the global table and both new keys. A change never
  unloads a backend and sends `notifications/tools/list_changed`.

### 4.2 Semantics

- **`strip_output_schema`.** View time only: `outputSchema` is removed from every listed tool of the
  server. Results are untouched and keep `structuredContent`. The disk catalog keeps the schema, and
  `tool_hints` still sees it (so `cache.on_hit = "reference"` stays refused for such tools). Caveat in
  the docs: a client that validates structured output loses the schema.
- **Per-tool `encode`.** `transform_result(tool, ..)` uses `tools.<tool>.encode` when present, else
  `optimize.encode`. `encode = "none"` on a tool exempts it from a server-wide `toon`. The existing
  rule stays: only when lossless and at least 20% smaller. Tag `toon` as today.
- **`auto = "safe"`.** Applies to a server only when it has no `[servers.<name>.optimize]` table (an
  empty table opts out). Its policy is: `description_max_chars = auto_description_max_chars`,
  `minify_json = true`, `max_result_bytes = auto_max_result_bytes`, and `strip_output_schema` when the
  server's raw tool list (compact JSON) is larger than `auto_strip_output_schema_bytes`. Per-tool
  entries (`default_args`, `keep`, `drop`, `encode`) of that server still apply on top.
- `auto` never sets `tools_allow`, `tools_deny`, `strip_schema_descriptions`, `encode`, `cache` or
  `batch`. It lists `mcpdoze__result_get` when truncation is on (one tool added, none hidden).
- `ServerPolicy::auto(global, server) -> ServerPolicy` in new `core/router/optimize/auto.rs`;
  `Router::set_auto(Option<GlobalOptimizeConfig>)`; `Router::policy(name)` returns the compiled table
  policy, else the auto policy, else `None`.

### 4.3 Protocol-safety rules (additions to OPTIMIZE.md "Protocol rules")

- A result with `isError: true` or a JSON-RPC error is never changed, under `auto` as well.
- Stripping `outputSchema` never changes a result.
- `auto` never changes `inputSchema`, tool names, annotations or the number of backend tools.
- Stateless clients: no truncation and no cache (unchanged); list transforms and minify apply.

### 4.4 Preview and suggest

- Admin: `GET /admin/v1/optimize/preview[?server=NAME]` returns
  `{ "auto": "off", "servers": [ { "server", "source": "none|table|auto", "tools", "tools_listed",
  "raw_bytes", "listed_bytes", "est_raw_tokens", "est_listed_tokens", "output_schema_bytes",
  "description_bytes" } ] }` (types `OptimizePreviewResponse`, `ListPreview`).
  Engine: `Router::list_preview(server: Option<&str>)` in new `core/router/optimize/preview.rs`.
- CLI: `mcpdoze optimize preview [--server NAME] [--json]` prints one row per server: raw KB, listed
  KB, saved %, estimated tokens, `outputSchema` share, source.
- CLI: `mcpdoze optimize suggest [--since 7d] [--server NAME] [--top 5] [--apply] [--json]`.
  Input: the stats summary (files, works with the broker down) and the preview (broker up; without it
  only result rules run and the output says so). Engine: pure `suggest(summary, previews, config)` in
  new `core/suggest.rs`. Rules, each printed as a TOML fragment with a projected saving comment:

| # | Condition | Suggestion | Applied by `--apply` |
|---|---|---|---|
| 1 | `output_schema_bytes` >= 4096 and >= 20% of `raw_bytes` | `strip_output_schema = true` | yes |
| 2 | `description_bytes / tools` > 300 | `description_max_chars = 240` | yes |
| 3 | a tool with `p95_bytes_out` > 32768 | `max_result_bytes = 32768` | yes |
| 4 | a tool with `avg_bytes_out` >= 8192 and `calls` >= 5 | `[servers.x.tools.t] encode = "toon"` | no, commented out |
| 5 | a tool with `calls` >= 50, `avg_bytes_out` < 4096, `share` >= 0.5 | comment: `batch = "read-only"` or a `default_args` field filter | no |
| 6 | a tool with `dup_calls / calls` >= 0.2 | comment: `cache` for read-only tools | no |

- `--apply` writes only keys the config does not already set, validates the merged config
  (`Config::validate`) before writing, backs the file up as `config.toml.bak-<UTC yyyymmddHHMMSS>`,
  then calls `POST /reload` when the broker answers. It prints the backup path. Any validation error
  aborts with the file untouched.
- Projections: list savings are exact (the preview engine run with the suggested policy); result
  savings are estimates from `p95`/`avg` and labelled "estimate".

## 5. M13: fewer failed calls

### 5.1 Config

```toml
[servers.example]
start_timeout = "120s"     # new, optional; overrides [broker] start_timeout; alias: init_timeout
retry_read_only = true     # new, bool, default true; false = never retry a call after a crash
```

- `start_timeout`: 1 s to 10 min. `Applied::same_launch` ignores it and `retry_read_only` (no unload
  on change), as it does for `call_timeout`.
- No keys for the start retry, the auth rule or the `config_error` rule.

### 5.2 Failure classes (`core/backend/failure.rs`, new)

`FailClass`: `Crash`, `StartTimeout`, `StartExit` (exited before `initialize` answered), `SpawnFailed`,
`InitError`, `Http`, `Auth`, `ConfigError`. `Conn::initialize` returns `Result<Value, StartError>`
(`StartError { class, message }`) in place of `String`. `State::Failed` carries
`Failure { class, kind, cause, until, signature }`.

| Class | Detected by | `failures` | Wait before the next start |
|---|---|---|---|
| `Crash`, first after a healthy run | `on_closed`, `failures == 1` | +1 | 0 (next call restarts at once) |
| `Crash`, repeated | `on_closed` | +1 | `backoff(failures - 1)` |
| `StartTimeout`, `StartExit`, `InitError`, `Http` | `run_start` | +1 | `backoff(failures)` as today |
| `Auth` | HTTP 401/403 during `initialize` | unchanged | 0 (every call tries again) |
| `ConfigError` | rule below | held at its value | fixed `CONFIG_RECHECK` = 30 s |

- **Deterministic rule.** `SpawnFailed` with `NotFound` or `PermissionDenied` is `ConfigError` at once.
  Otherwise a start failure is promoted when the previous start failure has the same signature
  (class, exit code, hash of the cause line with digits removed) and both failed within
  `DETERMINISTIC_WINDOW` = 10 s of their spawn.
- **One transparent start retry.** When a start fails with `StartTimeout`, `StartExit` or `InitError`
  and `failures` was 0, `run_start` starts once more before leaving `Starting`. Waiting callers see one
  start; the wait is at most twice `start_timeout`. Together with the rule above the first call to a
  broken server already returns `config_error` with the cause.
- **Cause line.** One line, at most 200 characters, scrubbed with the `diag` scrubber (exact-match env
  and header values, home, user, host, tokens) whatever the debug mode. Source: the last stderr line
  that looks like an error (`Error`, `Cannot find module`, `ModuleNotFoundError`, `not recognized`,
  `command not found`, `ENOENT`, `No such file`, `Traceback`, `panic`), else the last non-empty stderr
  line, else the broker's own reason (`program not found: <launcher basename>`, `no output before the
  start timeout`, `upstream answered HTTP 401`). The cause is never written to the statistics log.
- A pinned instance (`respawn_pinned`) in `Auth` or `ConfigError` waits `backoff_max` between
  attempts so it cannot spin.
- `Instance::failure() -> Option<FailureView { class, kind, cause, retry_in }>` for `status`.

### 5.3 Error texts (JSON-RPC `-32000`, exact formats)

```text
backend unavailable: <kind>: <cause>; retry in <S> s
backend cannot start (config_error): <cause>; next attempt in <S> s, or fix the server and run "mcpdoze reload"
backend authentication failed (http_auth): <cause>; update the credential and call again
backend did not answer within <S> s (call_timeout)                      (unchanged)
backend connection closed (retried once after a backend crash)          (5.5, second failure)
```

- `<kind>` is the `diag` kind name: `init_timeout`, `init_no_output`, `init_error`, `exit_unexpected`,
  `spawn_failed`, `http_status`, `connect_failed`. `<S>` is whole seconds, rounded up, at least 1.
- `classify_fail` order: `(call_timeout)` -> `stalled`; `(config_error)` -> `config_error`;
  `(http_auth)` -> `http_auth`; `connection closed` -> `crash_in_flight`; `; retry in ` ->
  `backoff_rejected`; else `backend_unavailable`.
- `GET /status`: `InstanceStatus` and `ServerStatus` gain `fail_class`, `last_cause`,
  `retry_in_secs` (all optional). `mcpdoze status` prints `cause:` and `retry in` under a failed
  server. `last_error` keeps its content.

### 5.4 Slow cold starts and `tools/list`

- Per-server `start_timeout` (5.1) and the start retry (5.2).
- **Stale catalog fallback** in `catalog_entries`: when no valid entry exists but a stored entry with
  another fingerprint does, serve it at once and queue one deduplicated background refresh (probe
  allowed when `probe = true`). When there is no entry at all and the live list fails or times out,
  skip the server as today and queue one background refresh on the running connection;
  `apply_entry` then emits `list_changed`. New `Catalog::entry_any(server, ckey)`.
- A stale entry is never used for `tool_hints` decisions that widen behaviour: the cache and the
  read-only retry treat a tool as read-only only from a valid (fingerprint-matching) entry.
- `LIST_TIMEOUT` stays 30 s. No `list_timeout` key.

### 5.5 Retry of read-only calls after a crash in flight

- Scope: `tools/call` only, when the valid catalog entry has `annotations.readOnlyHint == true`,
  `retry_read_only` is true, the outcome is `CallError::Closed` after the request was sent, the agent
  has not cancelled, and this call has not been retried. One retry, never more.
- Flow in `forward_traced`: record the crash as today, acquire again (zero first-crash backoff starts
  a fresh process), send the same params with the same progress token under a new backend id. The
  session's in-flight entry and cancel channel stay registered for the whole call; `CancelOnDrop`
  covers the attempt in progress. `call_timeout` applies per attempt.
- Params are cloned before the first send only for read-only tools.
- Accounting: one `call` event with `retried: true`; `acquire` and `backend` times are summed;
  `cold_start` is that of the first attempt. The failure log keeps the `crash_in_flight` record.
- Never retried: tools without the hint, `tools/call` on a stale or missing catalog entry, stalled
  calls, cancelled calls, `resources/read`, `prompts/get`.
- Known effects, documented: progress may restart, a server-to-client request (elicitation) may be
  asked twice, and a server whose `readOnlyHint` is wrong runs the call twice (the opt-out exists for
  this).

### 5.6 `error_class` for `isError` results

- Pure `stats::error_class::classify(text) -> &'static str` over the first line (at most 200 bytes) of
  the first text block, lower-cased. Order: `rate_limit` (`rate limit`, `too many requests`, `429`,
  `quota`), `auth` (`unauthor`, `not logged in`, `log in`, `login`, `authenticat`, `forbidden`,
  `permission denied`, `credential`, `token expired`, `401`, `403`), `timeout` (`timed out`,
  `timeout`, `deadline`), `not_found` (`not found`, `no such`, `does not exist`, `404`), else `other`.
- Set only when `result.isError == true`. The text is never stored or logged.

### 5.7 Behaviour changes without a config change (M13)

1. The first crash after a healthy run no longer delays the next call by 1 s.
2. A first failed start is retried once before the call fails (longer wait, at most 2x timeout).
3. An HTTP backend answering 401/403 at start is retried on every call (no backoff).
4. A deterministic start failure is re-attempted every 30 s instead of 1 s to 60 s.
5. Refusal texts changed (5.3); `; retry in ` stays, the unit is now seconds.
6. `tools/list` may contain a stale tool list until the background refresh lands.
7. Read-only tool calls may run twice on the backend after a crash.

## 6. M14: lifecycle tuning

### 6.1 Guidance and `doctor`

Summary fields per server (computed in `SummaryBuilder`, 3.3):

- `resident_s`: sum of `interval_s` of samples in which the server had a running instance.
- `call_minutes`: distinct UTC minutes with at least one call. `idle_tail_share` =
  `1 - min(call_minutes * 60, resident_s) / resident_s`.
- `gap_p90_s`: 90th percentile of gaps between consecutive calls that are shorter than 10 min.
  `suggested_idle_ttl_s` = `clamp(round_up_30(1.5 * gap_p90_s), 60, 600)`, absent under 20 calls.
- `cold_p95_ms` (p95 of `spawn_wait_ms` over cold calls), `startup_p95_ms` (spawn events).

`doctor` (reads `GET /stats?since=7d`, else the files):

- `warn` when `resident_s >= 1800`, `idle_tail_share >= 0.8` and `avg_private_mb >= 100`:
  `<server>: resident <M> min, calls in <C> of them (idle tail <P>%, <MB> MB); hint: set idle_ttl = "<T>s" in [servers.<server>]`.
- `info` when `cold_p95_ms >= 5000` and `cold_start_rate >= 0.2`:
  `hint: prewarm = "session", or a longer idle_ttl`.

### 6.2 Prewarm

```toml
[servers.example]
prewarm = "off"            # off | startup | session
```

- `startup`: start the shared instance when the server is registered (broker start, reload).
- `session`: start it when a session is created or a stateless client key is first seen (or seen
  again after ageing out), so the cold start overlaps the agent's own start-up.
- Only `scope = "shared"`; other scopes are a validation error. The normal idle TTL applies afterwards.
- A prewarm is one start attempt through `Instance::prewarm()`. It honours backoff and failure
  classes, never retries on its own, and is skipped while the memory budget is exceeded.
- "Used at a known time": no scheduler in the broker. `POST /admin/v1/servers/{name}/start` ->
  `StartResponse { name, state, startup_ms }` and `mcpdoze start <NAME>` let the OS scheduler do it.
- Stats: `spawn.prewarm = true`; such a spawn has no `cold_start` call.

### 6.3 Memory budget

```toml
[broker]
memory_budget_mb = 0       # u64; 0 = off, else >= 64; private MB over all running backends

[servers.example]
memory_limit_mb = 2048     # optional u64, >= 16; this server alone
```

- New `core/router/governor.rs`: a task that runs every 30 s only while a budget or a limit is set.
- Over the global budget: unload the largest idle instance, repeat until under budget or no idle
  instance is left. Over a server limit: unload that server's idle instances.
- Idle means `Running`, nothing in flight, not pinned by a subscription. The check and the stop are
  one critical section (`Instance::unload_if_idle(UnloadReason::Memory) -> bool`). A call in flight is
  never interrupted; a busy server over its limit is logged once per minute at `warn`.
- `UnloadReason::Memory` (`"memory"`); it does not count as a failure and adds no backoff.

## 7. Work packages

Tiers: `haiku` mechanical, `sonnet` default, `opus` only where justified. Every package: SPDX header
in new source files, doc comments on public items, no `unsafe`, no machine data in fixtures (mock
servers only), never log or return env or header values. Implementers do not commit and do not run
`git add`; they hand back the list of files changed. A file listed under one package must not be
edited by another package of the same wave.

Shared-file ownership by wave (the owner is the only writer in that wave):

| File | W0 | W1 | W2 | W3 | W4 |
|---|---|---|---|---|---|
| `core/stats.rs`, `core/stats/*` | WP-1 | - | - | - | - |
| `core/config/*`, `core/admin/api.rs` | WP-2 | - | - | - | - |
| `kit/src/**`, `kit/tests/mock.rs`, `kit/tests/support/harness.rs` | WP-3 | - | - | - | - |
| `core/router/mod.rs` | - | WP-4 | WP-8 | WP-11 | - |
| `core/router/usage.rs`, `core/router/clients.rs` | - | WP-4 | - | WP-11 | - |
| `core/backend/*` | - | WP-5 | - | - | - |
| `core/router/lists.rs`, `core/router/catalog.rs` | - | WP-6 | - | - | - |
| `core/router/forward.rs` | - | - | WP-7 | - | - |
| `core/router/optimize/*` | - | - | WP-8 | - | - |
| `core/admin/mod.rs`, `cli/commands/mod.rs`, `cli/commands/tests.rs`, `kit/tests/admin.rs` | - | - | WP-9 | WP-10 | WP-12 |
| `cli/cli.rs`, `cli/client.rs` | - | - | - | WP-10 | WP-12 |
| `cli/commands/doctor.rs` | - | - | - | - | WP-12 |
| `core/lib.rs` (one `pub mod` line) | - | - | - | WP-10 | - |
| `docs/**`, `README.md`, `CHANGELOG.md` | - | - | - | - | WP-13 |

A package that needs a later owner's file hands back a note ("WP-9: call `Router::set_x` in
`Control::apply`") instead of editing it.

### WP-1 (sonnet): statistics schema and maths, W0

- Goal: every new log and summary field of 3.3, the sample maths of 3.2, seeding, `error_class`.
- Owns: `core/stats.rs`, `core/stats/tests.rs`, new `core/stats/error_class.rs`.
- Interfaces for others: `SampleInput { clients, stateless_clients, configured }`,
  `ConfiguredServer`, `stats::client_key(salt, ip, ua) -> u64`, `CallEvent { error_class, retried }`,
  `SpawnEvent { prewarm }`, `error_class::classify`, the summary fields of 3.3 and 6.1.
- Deps: none.
- Tests (`core/stats/tests.rs`): identity `saved_total = saved_idle + saved_sharing`; one client, all
  unloaded, measured -> positive total; `N = 0`; per-session scope has no sharing; old-format sample
  lines still parse and are excluded from the new averages; `classify` table; `idle_tail_share`,
  `gap_p90_s` and `suggested_idle_ttl_s` on a synthetic event list; seeding from a log tail.

### WP-2 (haiku): config keys and admin API types, W0

- Goal: the keys of 4.1, 5.1, 6.2, 6.3 with validation, and the serde types of the new endpoints.
- Owns: `core/config/mod.rs`, `core/config/optimize.rs`, `core/config/tests.rs`, `core/admin/api.rs`.
- Exact additions: `Config.optimize: GlobalOptimizeConfig`; `OptimizeConfig.strip_output_schema`;
  `ToolOptConfig.encode: Option<Encode>`; `ServerConfig.start_timeout: Option<Duration>` with
  `#[serde(alias = "init_timeout")]`, `retry_read_only: bool` (default true, not serialised when
  true), `prewarm: Prewarm { Off, Startup, Session }`, `memory_limit_mb: Option<u64>`;
  `BrokerConfig.memory_budget_mb: u64`; `ServerConfig::start_timeout_or(&BrokerConfig)`.
  API types: `OptimizePreviewResponse`, `ListPreview`, `StartResponse`, and `fail_class`,
  `last_cause`, `retry_in_secs` on `InstanceStatus` and `ServerStatus` (`#[serde(default)]`).
- Validation: the ranges stated in 4.1, 5.1, 6.2, 6.3; `prewarm` with a non-shared scope is an error;
  `optimize_changed` / `changed_servers` cover the global table and the new keys.
- Deps: none.
- Tests (`core/config/tests.rs`): parse and round-trip of every key; each range error; the alias; an
  old config serialises byte-identical (no new key emitted at defaults); `optimize_changed` flips for
  `auto` and for `strip_output_schema`.

### WP-3 (haiku): mock knobs and harness helpers, W0

- Goal: the mock behaviour the later tests need.
- Owns: `kit/src/bin/mock_mcp_stdio.rs`, `kit/src/bin/mock_mcp_http.rs`, `kit/src/lib.rs`,
  `kit/tests/mock.rs`, `kit/tests/support/harness.rs`.
- Stdio knobs (builder methods on `MockServerSpec`): `--state-dir DIR` (launch counter file, lets a
  knob depend on the launch number); `--fail-starts N` (the first N launches print
  `Error: Cannot find module 'example-missing'` to stderr and exit 1; `0` with `--fail-always` =
  every launch); `--slow-first-start MS` (start delay on launch 1 only); `--list-delay-ms MS`;
  `--crash-on-tool NAME` with `--crash-once` (exit while that call is in flight, on launch 1 only);
  `--tool-error TEXT` (tool `fail` returns `isError: true` with TEXT); `--big-output-schema BYTES`
  (pads every tool's `outputSchema`).
- HTTP knobs (`MockHttpSpec`): `--auth-fail-until FILE` (401 on every request until FILE exists).
- Harness: `Client::stateless(addr, user_agent)` (2026-07-28 requests, no session header).
- Deps: none. Tests: one `mock.rs` test per knob.

### WP-4 (sonnet): M11 wiring, W1

- Goal: client identity (3.1), sampler input, recording of `error_class`, new `fail` values.
- Owns: `core/router/usage.rs`, `core/router/session.rs`, `core/router/mod.rs`, new
  `core/router/clients.rs`, `core/http/mod.rs`, new `kit/tests/stats_memory.rs`.
- Also: `CallExtras.retried: bool` (written to the event; set by WP-7 later); `classify_fail` per 5.3
  (text contract only, no dependency on WP-5 code); `measure()` fills `configured` and the counts.
- Deps: WP-1, WP-3.
- Tests (`kit/tests/stats_memory.rs`): two stateless clients with different user agents -> a sample
  with `clients = 2`; one session, server idle-unloaded -> `saved_total_mb > 0` in `stats --json`
  (the M11 acceptance); same user agent twice -> 1 (documented fallback); the log holds no address,
  user agent or key; an `isError` call logs `error_class` and not the text.

### WP-5 (opus): lifecycle failure classes, W1

- Opus because: the start retry, zero first-crash backoff, class-dependent backoff and the pinned
  respawn all change the single-lock state machine whose races M3 tests guard.
- Goal: 5.2 and the lifecycle half of 5.3, plus the lifecycle API M14 needs.
- Owns: `core/backend/lifecycle.rs`, `core/backend/mod.rs`, `core/backend/http.rs`,
  `core/backend/stdio.rs`, `core/backend/jsonrpc.rs`, new `core/backend/failure.rs`, new
  `kit/tests/failures_start.rs`.
- Interfaces for others: `Instance::failure()`, `Instance::prewarm() -> Result<(), CallError>`,
  `Instance::unload_if_idle(UnloadReason) -> bool`, `UnloadReason::Memory`,
  `LifecycleEvent::Spawned { prewarm: bool, .. }`, `BackendSpec.retry_read_only` (default true).
- Invariants to keep and test: one start at a time; waiters wake once per start; never unload with a
  call in flight; `shutdown_for` during the retry wins; generation changes on every spawn.
- Deps: WP-3.
- Tests: paused-time unit tests in `lifecycle.rs` for every row of the 5.2 table;
  `kit/tests/failures_start.rs`: `--fail-always` -> the first call returns the `config_error` text
  with the module line and spawns exactly twice, later calls within 30 s spawn nothing;
  `--fail-starts 1` -> the first call succeeds (transparent retry); `--slow-first-start` above the
  timeout -> the first call succeeds; HTTP `--auth-fail-until` -> `http_auth` text, then success on
  the very next call once the file exists, with no wait; a canary env value printed on stderr is
  absent from the returned text; first crash then immediate call succeeds, second crash backs off.

### WP-6 (sonnet): stale catalog fallback, W1

- Goal: 5.4.
- Owns: `core/router/lists.rs`, `core/router/catalog.rs`, new `kit/tests/failures_list.rs`.
- Deps: WP-3.
- Tests: an entry with a foreign fingerprint is listed with zero backends running and a refresh
  follows (`list_changed` seen); `--list-delay-ms` above `LIST_TIMEOUT` (use the test tuning) with no
  entry -> the list answers without the server, the next list has it; a stale entry does not make a
  tool read-only for the cache.

### WP-7 (opus): read-only retry, W2

- Opus because: a second attempt inside `forward_traced` must stay correct for cancellation,
  `CancelOnDrop`, in-flight accounting, progress routing and single recording.
- Goal: 5.5 and the retry text of 5.3.
- Owns: `core/router/forward.rs`, new `kit/tests/failures_retry.rs`.
- Deps: WP-4 (`CallExtras.retried`), WP-5 (zero first-crash backoff, `retry_read_only`).
- Tests: `--crash-on-tool r --crash-once` with `r` read-only -> the call succeeds, one `call` event
  with `retried`, two spawns; the same tool without the hint -> `crash_in_flight`, one spawn until the
  next call; crash on both attempts -> the retry text, no third spawn; cancel during the second
  attempt -> `request cancelled` and nothing left in flight; `retry_read_only = false` -> no retry.

### WP-8 (sonnet): M12 engine, W2

- Goal: 4.2, 4.3 and the preview engine of 4.4.
- Owns: `core/router/optimize/mod.rs`, `view.rs`, `result.rs`, new `auto.rs`, new `preview.rs`,
  `core/router/mod.rs` (`policy` fallback, `set_auto`), new `kit/tests/optimize_auto.rs`.
- Deps: WP-2, WP-3.
- Tests: `--big-output-schema` with `strip_output_schema = true` -> `listed_bytes <= 0.6 * raw_bytes`
  and a call still returns `structuredContent` (the M12 acceptance); `auto = "safe"` -> same backend
  tool names as `off`, an `isError` result byte-identical, a server with an empty `optimize` table
  untouched, strip only above the threshold; per-tool `encode = "none"` exempts a tool from a
  server-wide `toon`; `set_auto` uses the test's direct `Router` call (admin wiring is WP-10).

### WP-9 (sonnet): M11 and M13 surface, W2

- Goal: `build_spec` uses `start_timeout_or` and `retry_read_only`; `same_launch` ignores both;
  status fields of 5.3; `render_stats` memory block of 3.4; `render_status` cause lines.
- Owns: `core/admin/mod.rs`, `cli/commands/mod.rs`, `cli/commands/tests.rs`, `kit/tests/admin.rs`.
- Deps: WP-1, WP-2, WP-5.
- Tests: render goldens in `commands/tests.rs`; `admin.rs`: a failed server shows `fail_class`,
  `last_cause`, `retry_in_secs`; changing `start_timeout` on reload keeps the pid.

### WP-10 (sonnet): M12 admin and CLI, W3

- Goal: the preview endpoint, `set_auto` on apply, `optimize preview` and `optimize suggest`.
- Owns: `core/admin/mod.rs`, `core/lib.rs`, new `core/suggest.rs`, `cli/cli.rs`, `cli/client.rs`,
  `cli/commands/mod.rs` (dispatch), new `cli/commands/optimize.rs`, new `kit/tests/optimize_cli.rs`.
- Deps: WP-8, WP-9 merged.
- Tests: unit table for the six suggest rules; `optimize_cli.rs`: `suggest --apply` on a config with
  a large `outputSchema` writes a backup, the result validates, `preview` then shows the smaller list
  (the "applies cleanly" acceptance); a key already set is not overwritten; an invalid merge leaves
  the file untouched; toggling `auto` by reload keeps the pid and emits `list_changed`.

### WP-11 (sonnet): M14 engine, W3

- Goal: 6.2 and 6.3 inside the router.
- Owns: new `core/router/governor.rs`, `core/router/mod.rs`, `core/router/clients.rs`,
  `core/router/usage.rs` (`prewarm` on the spawn event, `measure` shared with the governor), new
  `kit/tests/lifecycle_tuning.rs`.
- Interface for WP-12: `Router::set_lifecycle(LifecyclePolicy { budget_mb, limits, prewarm })`,
  `Router::start_server(name) -> Result<Duration, String>`.
- Deps: WP-4, WP-5.
- Tests: `prewarm = "session"` with `startup_delay_ms` -> after a client connects and the server is
  up, the first call has `cold_start = false` and `spawn_wait_ms = 0` (the M14 prewarm acceptance,
  compared with the same replay without prewarm); `startup` spawns with no client; a budget below
  two mocks' size unloads the larger idle one with reason `memory` and never one with a call in
  flight (`delay_ms`); a prewarm failure leaves the normal failure state.

### WP-12 (sonnet): M14 surface, W4

- Goal: `Control::apply` passes the lifecycle policy; `POST /servers/{name}/start`; `mcpdoze start`;
  `doctor` hints of 6.1.
- Owns: `core/admin/mod.rs`, `cli/cli.rs`, `cli/client.rs`, `cli/commands/mod.rs`,
  `cli/commands/doctor.rs`, `cli/commands/tests.rs`, `kit/tests/admin.rs`, new
  `kit/tests/doctor_hints.rs`.
- Deps: WP-10, WP-11 merged.
- Tests: `doctor_hints.rs` writes a synthetic statistics file (placeholder server names) with a long
  idle tail and asserts the `idle_ttl` hint, and none for a busy server (the M14 doctor acceptance);
  `start` on a stopped server returns `running`; CLI parse tests.

### WP-13 (haiku): documentation and changelog, W4

- Goal: user documentation from this plan and the hand-back notes of every package.
- Owns: `docs/**` except this file, `README.md`, `CHANGELOG.md`.
- Deps: all code packages merged (runs beside WP-12; no cargo build).
- Contents: section 9. Acceptance: `scripts/pii-lint.ps1` clean; every key, field, endpoint and
  command of sections 3 to 6 appears in the named document; examples use `example` placeholders.

## 8. Waves, isolation and commit order

| Wave | Parallel packages | Heavy builds | Gate before the next wave |
|---|---|---|---|
| W0 | WP-1, WP-2, WP-3 | 3 | fmt, clippy, full test on the merged tree |
| W1 | WP-4, WP-5 (opus), WP-6 | 3 | same; M11 acceptance and start-failure tests green |
| W2 | WP-7 (opus), WP-8, WP-9 | 3 | same; M13 acceptance complete |
| W3 | WP-10, WP-11 | 2 | same; M12 acceptance complete |
| W4 | WP-12, WP-13 | 1 | section 11 |

- **Isolation.** Parallel implementers must not compile in one working tree: each sees the others'
  half-written files and they contend for one `target` lock. Give each implementer its own git
  worktree of this repository (outside the repository directory) and its own `CARGO_TARGET_DIR`. The
  coordinator copies exactly the owned files back and refuses a hand-back that touches another
  package's file.
- **Headroom.** At most three cargo builds at once (16 GB). Check headroom before each wave and
  between waves; implementers run `cargo test -p <crate> --test <file>` for their own tests and leave
  the full workspace run to the gate. Use `-j 4` when three builds run.
- **Commit order** (coordinator only, path-limited, `git commit -s`, Conventional Commits, no push):
  WP-2, WP-1, WP-3; then WP-5, WP-6, WP-4; then WP-9, WP-8, WP-7; then WP-11, WP-10; then WP-12,
  WP-13. One commit per package, for example `feat(stats): baseline and split memory saving (M11)`,
  `feat(config): v0.4 keys`, `test(testkit): v0.4 mock knobs`, `fix(backend): failure classes and
  actionable backoff errors (M13)`, `feat(optimize): strip_output_schema and auto mode (M12)`,
  `docs: v0.4`. Run the gate on the merged tree before each commit of a wave is final; if a wave's
  merge fails the gate, the owner of the failing file fixes it before the next wave starts.
- The version bump to 0.4.0 is a separate coordinator commit after W4.

## 9. Docs to update (WP-13)

- `docs/STATS.md`: fields of 3.3; rewrite "Comparing with direct servers" around baseline, idle,
  sharing and lower bound; the client-identity fallback; `error_class`, `retried`, new `fail` values,
  `unload.reason = memory`, `spawn.prewarm`; the M14 summary fields.
- `docs/OPTIMIZE.md`: `strip_output_schema` and its caveat, per-tool `encode`, `[optimize] auto` with
  the exact list of what it does and never does, the stateless-client limit, preview and suggest.
- `docs/CONFIGURATION.md`: `[optimize]`, `start_timeout` (alias), `retry_read_only`, `prewarm`,
  `memory_limit_mb`, `memory_budget_mb`.
- `docs/ADMIN_API.md`: `/optimize/preview`, `/servers/{name}/start`, status and stats additions.
- `docs/TROUBLESHOOTING.md`: replace "There is no `prewarm` setting"; new entries for `config_error`,
  `http_auth` and the error texts of 5.3; the 5.7 list.
- `docs/DEBUG.md`: how the failure classes relate to the recorded kinds.
- `docs/ARCHITECTURE.md`: `backend/failure.rs`, `router/governor.rs`, `router/clients.rs`.
- `docs/DEVELOPMENT_PLAN.md`: M11 to M14 status rows, link to this plan.
- `CHANGELOG.md`: a `0.4.0` section, one group per milestone, 5.7 under "Changed behaviour".

## 10. Risks, cut line, non-goals

| Risk | Mitigation |
|---|---|
| The start retry or zero first-crash backoff reintroduces a lifecycle race | WP-5 on opus; invariants listed; existing M3 race tests must stay green unchanged |
| A wrong `readOnlyHint` makes a retried call run twice | One retry only; valid catalog entry required; `retry_read_only = false`; documented |
| The cause line leaks a secret into the agent's context | Scrubber on every cause; exact-match env and header scrub; 200-character cap; canary test in WP-5 |
| The baseline overstates the saving | Lower-bound client count; unmeasured servers count 0; "estimate" label and assumptions printed; old figure kept beside it |
| `auto` breaks a client that validates structured output | Default `off`; strip only above a threshold; an empty table opts a server out |
| A stale tool list offers a tool that is gone | Background refresh at once; the existing stale-catalog path on a rejected call; `list_changed` |
| `suggest --apply` damages a config | Validate before write, timestamped backup, never overwrite a set key, comments-only for risky rules |
| Parallel packages collide | Ownership table in section 7; worktrees; hand-back notes instead of cross-edits |
| Tests that assert old error text or old backoff timing fail | WP-5 and WP-9 update them in their own files; others are reported to the coordinator |

**Cut line** (drop from the top first):

1. `optimize suggest` rules 4 to 6 (comment-only advice).
2. `memory_limit_mb` per server (keep the global budget).
3. `prewarm = "startup"` (keep `session` and `mcpdoze start`).
4. `optimize suggest --apply` (keep the printed snippet).
5. `gap_p90_s` / `suggested_idle_ttl_s` (the `doctor` hint then says "lower idle_ttl" without a value).
6. Seeding `per_instance_mb` after a restart.
7. The whole memory budget (6.3).

Never cut: M11 maths and client count, failure classes with the error texts, auth without backoff,
per-server `start_timeout`, the stale catalog fallback, `strip_output_schema`.

**Not to do:**

- No summarising of results with a model and no server-side computation.
- No raw frame or result capture; no error text, stderr line, address or user agent in the
  statistics log.
- No retry of a tool without `readOnlyHint`, no second retry, no retry of a stalled call.
- No hiding of tools, cache or `encode` under `auto`; `auto` stays `off` by default in v0.4.
- No trust in `X-Forwarded-For` or any client-supplied identity for counting.
- No scheduler inside the broker, no unload of a server with a call in flight, no new dependency
  without a `cargo deny` pass, no `unsafe` outside `proctree`, no statistics schema version bump.
- No change to `docs/decisions/0003` (deferred tools stay unbuilt).

## 11. Final verification (coordinator, PowerShell 7, from the repository root)

```powershell
git status --short                                   # only files owned by the packages
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo test -p mcpdoze-testkit --test stats_memory --test failures_start --test failures_list `
  --test failures_retry --test optimize_auto --test optimize_cli --test lifecycle_tuning `
  --test doctor_hints
cargo deny check                                      # if installed locally; CI runs it
pwsh -File scripts/pii-lint.ps1
git grep -L "SPDX-License-Identifier: GPL-3.0-or-later" -- "crates/**/*.rs"   # must print nothing
git grep -n "unsafe" -- "crates/**/*.rs" ":!crates/**/proctree/**"            # forbid attributes only
git log --format="%h %s | %(trailers:key=Signed-off-by,valueonly,separator=%x2C)" origin/main..HEAD
```

Then check by hand:

- [ ] Every commit since `origin/main` is a Conventional Commit with a sign-off; nothing was pushed.
- [ ] A v0.3 config file loads unchanged and `mcpdoze list --json` round-trips it without new keys.
- [ ] `mcpdoze stats` on a one-session run with idle-unloaded servers shows a positive "saved total"
      and the "estimate" label; a v0.3 log still summarises.
- [ ] `mcpdoze optimize preview` shows at least 40% reduction for the `--big-output-schema` mock with
      one switch; with `auto = "safe"` no backend tool disappears and an `isError` result is unchanged.
- [ ] Each field failure kind has a green test: deterministic start failure, auth failure, backoff
      text, slow cold start, list timeout, crash in flight on a read-only tool, `isError` class.
- [ ] No test fixture, doc example or error-text golden contains a user name, home path, host name,
      address or token; the stderr canary test passes.
- [ ] `doctor` prints the idle-tail hint for the synthetic log and none for a busy server.
- [ ] `docs/DEVELOPMENT_PLAN.md` status rows for M11 to M14 are updated and `CHANGELOG.md` has 0.4.0.
