# Call tools over HTTP

## Sub-features

Cached `tools/list` with prefixed names, `tools/call`, lazy backend start.

## How to get to it (user POV)

An agent connects to `/mcp` with the bearer token and calls
`<prefix>__<tool>`.

## Driving it with verify.ps1

After `add mock` (see [register.md](register.md)):

```text
verify mcp <run> tools/list
verify cli <run> status
verify mcp <run> tools/call '{"name":"mock__echo","arguments":{"text":"hi"}}'
verify cli <run> status
```

Proof: `tools/list` names `mock__echo` while `status` says `stopped`; the call
returns `"isError":false` with `hi` in the content; `status` then says
`running` with a PID and `CALLS 1`.

## Gotchas

- The catalog is read in the background after `add`. An empty tool list right
  after it is normal; wait a few seconds and list again. If it stays empty,
  `status` shows why.
