# Access control

## Sub-features

Bearer token, `Origin` and `Host` validation (DNS rebinding).

## How to get to it (user POV)

Any HTTP client on the machine reaching `/mcp`.

## Driving it with verify.ps1

```text
verify probe <run>
```

Proof, one line each: valid token `200`, no token `401`, wrong token `401`,
bad Origin `403`, bad Host `403`.

## Gotchas

- The probe covers `/mcp` only, not the admin API.
- Non-loopback binds (`allow_remote`) are not driven here.
