# MCPDoze feature map

All journeys start from a launched run (see [the skill](../SKILL.md)). A change
is proven by every journey it can affect, not by the most convenient one.

| Feature | File | Touches |
|---|---|---|
| Register and remove servers | [register.md](register.md) | `add`, `list`, `remove`, config file |
| Call tools over HTTP | [tool-calls.md](tool-calls.md) | catalog, `tools/list`, `tools/call`, lazy start |
| Idle unload and stop | [idle-unload.md](idle-unload.md) | TTL, `stop`, restart, `stats` |
| Access control | [access-control.md](access-control.md) | token, `Origin`, `Host` |
| Failures and diagnostics | [failures.md](failures.md) | `status`, `logs`, `debug` |
