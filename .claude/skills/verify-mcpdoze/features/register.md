# Register and remove servers

## Sub-features

`add`, `list`, `remove`; the change is saved to the config file and applied
without a restart.

## How to get to it (user POV)

`mcpdoze add <name> [--ttl D] -- <command> [args]`, then `mcpdoze list`.

## Driving it with verify.ps1

```text
verify cli <run> add mock --ttl 3s -- '{mock}' --state-dir '{state}'
verify cli <run> list
verify cli <run> remove mock
verify cli <run> list
```

Proof: `add` prints `added mock (prefix mock), saved to the config file`,
`list` shows the row with `REGISTERED yes`, and after `remove` the row is gone.
`local/verify/<run>/state/config.toml` gains and loses `[servers.mock]`.

## Gotchas

- `add` does not check that the program exists. A bad path shows up as `failed`
  in `status`.
- Registration starts the server once to read its tool list, so `launches` is
  already 1 before any call.
