# Failures and diagnostics

## Sub-features

Failed state with cause and backoff, `logs`, `debug on/show/export`.

## How to get to it (user POV)

A server that cannot start; `mcpdoze status`, `logs`, `debug`.

## Driving it with verify.ps1

```text
verify cli <run> debug on
verify cli <run> add broken -- '{mock}' --fail-always --state-dir '{state}'
# wait 4 seconds
verify mcp <run> tools/call '{"name":"broken__echo","arguments":{}}'
verify cli <run> status
verify cli <run> logs broken
verify cli <run> debug show
verify cli <run> debug export --stdout --strict
```

Proof: the call returns error `-32000` naming `config_error` and
`Cannot find module 'example-missing'`; `status` shows `failed` with a retry
time; `logs` has the stderr line; `debug show` lists an `exit_unexpected`
record.

## Gotchas

- Turn recording on before adding the server, or the first failure is missed.
- Give `debug export` `--stdout` or `--out '{evidence}/export.md'`; without
  either it writes into the current directory.
