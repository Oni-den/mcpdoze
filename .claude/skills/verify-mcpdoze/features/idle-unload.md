# Idle unload and stop

## Sub-features

Unload after `--ttl`, manual `stop` (`--force`), restart on the next call,
unload counts in `stats`.

## How to get to it (user POV)

Leave a server unused, or run `mcpdoze stop <name>`.

## Driving it with verify.ps1

After a successful call on a server added with `--ttl 3s`:

```text
verify cli <run> status            # running, IDLE_IN counting down
# wait 6 seconds
verify cli <run> status            # stopped, no PIDs
verify mcp <run> tools/call '{"name":"mock__echo","arguments":{"text":"again"}}'
verify cli <run> stats             # UNLOADS shows idle:1
```

Proof: the PIDs disappear, the second call succeeds, `{state}/launches` went up
by one, and the broker log in the evidence has `unloading backend server=mock`.

## Gotchas

- A short TTL can expire between two slow commands. Read `status` straight
  after the call.
- `memory: no samples yet` is normal: the sample interval is 60 s.
