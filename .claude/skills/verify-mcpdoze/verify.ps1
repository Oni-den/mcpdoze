# SPDX-License-Identifier: GPL-3.0-or-later
# Drives an isolated MCPDoze broker for verification. See SKILL.md.
# No param() block on purpose: CLI arguments, `--` included, pass through verbatim.
#
#   verify.ps1 launch
#   verify.ps1 doctor  <run>
#   verify.ps1 cli     <run> <mcpdoze arguments...>   ({mock}, {state}, {evidence} are expanded)
#   verify.ps1 mcp     <run> <method> [params-json]
#   verify.ps1 probe   <run>
#   verify.ps1 cleanup <run>

$ErrorActionPreference = 'Stop'
$repo = (Resolve-Path "$PSScriptRoot/../../..").Path
$root = Join-Path $repo 'local/verify'
$exe = if ($IsWindows) { '.exe' } else { '' }
$bin = Join-Path $repo "target/debug/mcpdoze$exe"
# The broker must not hold the caller's output pipe, or `launch` never returns
# when captured. Windows: the console-less daemon, started without redirection.
$daemon = if ($IsWindows) { Join-Path $repo 'target/debug/mcpdozed.exe' } else { $bin }
$mock = Join-Path $repo "target/debug/mock-mcp-stdio$exe"

# A developer shell may point MCPDOZE_* at a real broker. Never inherit that.
Get-ChildItem env: | Where-Object Name -like 'MCPDOZE_*' | ForEach-Object { Remove-Item "env:$($_.Name)" }

function Get-Run([string]$id) {
    if ($id -notmatch '^\d{8}-\d{6}-\d+$') { throw "bad or missing run id '$id'" }
    $dir = Join-Path $root $id
    $file = Join-Path $dir 'state/run.json'
    if (-not (Test-Path $file)) { throw "no live run '$id' (never launched, or cleaned up)" }
    $r = Get-Content $file -Raw | ConvertFrom-Json
    $env:MCPDOZE_CONFIG = "$dir/state/config.toml"
    $env:MCPDOZE_URL = $r.url
    $env:MCPDOZE_TOKEN_FILE = "$dir/state/token"
    $r
}

function Get-Broker($r) {
    $p = Get-Process -Id $r.pid -ErrorAction SilentlyContinue
    # Same id, same start time: a reused process id is not ours.
    if ($p -and $p.StartTime.ToUniversalTime().Ticks -eq $r.started) { $p }
}

function Write-Evidence([string]$id, [string]$text) {
    Add-Content (Join-Path $root "$id/evidence/transcript.log") "[$(Get-Date -Format HH:mm:ss.fff)] $text"
}

function Send-Mcp($r, $body, $headers) {
    Invoke-WebRequest "$($r.url)/mcp" -Method Post -ContentType 'application/json' `
        -Headers $headers -Body ($body | ConvertTo-Json -Depth 20 -Compress) `
        -SkipHttpErrorCheck -TimeoutSec 60
}

function Read-Mcp($response) {
    $text = if ($response.Content -is [byte[]]) { [Text.Encoding]::UTF8.GetString($response.Content) } else { $response.Content }
    $data = @($text -split "`n" | Where-Object { $_ -like 'data:*' } | ForEach-Object { $_.Substring(5).Trim() } | Where-Object { $_ })
    if ($data.Count) { $data[-1] } else { $text }
}

function Get-Headers([string]$id) {
    @{ Authorization = "Bearer $((Get-Content "$root/$id/state/token" -Raw).Trim())"; Accept = 'application/json, text/event-stream' }
}

$init = @{ jsonrpc = '2.0'; id = 1; method = 'initialize'; params = @{
        protocolVersion = '2025-11-25'; capabilities = @{}; clientInfo = @{ name = 'verify'; version = '0' } } }

$action, $id, $rest = $args
$rest = @($rest)

switch ($action) {
    'launch' {
        cargo build --quiet --manifest-path "$repo/Cargo.toml" -p mcpdoze -p mcpdoze-testkit
        if ($LASTEXITCODE) { throw 'cargo build failed' }
        $id = "$(Get-Date -Format yyyyMMdd-HHmmss)-$PID"
        $dir = "$root/$id"
        New-Item -ItemType Directory -Force "$dir/state", "$dir/evidence" | Out-Null
        $l = [Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback, 0); $l.Start()
        $port = $l.LocalEndpoint.Port; $l.Stop()
        $s = "$dir/state" -replace '\\', '/'
        # Every path is absolute, so nothing lands in the platform data directory.
        @"
[broker]
bind = "127.0.0.1:$port"
token_file = '$s/token'
catalog_dir = '$s/catalog'
log_dir = '$s/logs'

[stats]
dir = '$s/stats'

[debug]
dir = '$s/debug'
"@ | Set-Content "$s/config.toml"
        $argline = "--config `"$s/config.toml`""
        $p = if ($IsWindows) {
            Start-Process $daemon -ArgumentList $argline -WindowStyle Hidden -PassThru
        } else {
            Start-Process $daemon -ArgumentList "serve $argline" -PassThru `
                -RedirectStandardError "$dir/evidence/broker.stderr.log" -RedirectStandardOutput "$dir/evidence/broker.stdout.log"
        }
        $r = @{ pid = $p.Id; started = $p.StartTime.ToUniversalTime().Ticks; url = "http://127.0.0.1:$port" }
        $r | ConvertTo-Json | Set-Content "$s/run.json"
        foreach ($i in 1..100) {
            if ($p.HasExited) { break }
            try {
                if ((Send-Mcp $r $init (Get-Headers $id)).StatusCode -eq 200) {
                    Write-Evidence $id "launch: ready at $($r.url), pid $($p.Id)"
                    "ready run=$id url=$($r.url) evidence=local/verify/$id/evidence"
                    exit 0
                }
            } catch { }
            Start-Sleep -Milliseconds 100
        }
        if (-not $p.HasExited) { $p.Kill($true) }
        Get-ChildItem "$dir/state/logs/*.log", "$dir/evidence/*.log" -ErrorAction SilentlyContinue | Get-Content -Tail 20
        throw "broker did not become ready (run $id)"
    }
    'doctor' {
        $r = Get-Run $id
        $p = Get-Broker $r
        if (-not $p) { throw 'FAIL: our broker process is not running' }
        if ($p.Path -ne (Resolve-Path $daemon).Path) { throw "FAIL: pid $($p.Id) runs $($p.Path)" }
        if ($IsWindows) {
            $port = ([uri]$r.url).Port
            $owner = (Get-NetTCPConnection -LocalPort $port -State Listen).OwningProcess
            if ($owner -ne $r.pid) { throw "FAIL: port $port is owned by pid $owner" }
        }
        $newer = Get-ChildItem "$repo/crates" -Recurse -Filter *.rs | Where-Object LastWriteTime -gt $p.StartTime
        if ($newer) { "WARN: sources changed after launch; cleanup and launch again: $($newer.Name -join ', ')" }
        & $bin doctor
        if ($LASTEXITCODE) { throw "FAIL: mcpdoze doctor exit $LASTEXITCODE" }
        "OK: our broker, pid $($r.pid), $($r.url)"
    }
    'cli' {
        $r = Get-Run $id
        if ($rest[0] -in 'autostart', 'import', 'hook', 'serve') {
            throw "refused: '$($rest[0])' reaches outside the run directory (see SKILL.md)"
        }
        $state = "$root/$id/state" -replace '\\', '/'
        $argv = @($rest | ForEach-Object { "$_".Replace('{mock}', $mock).Replace('{state}', $state).Replace('{evidence}', "$root/$id/evidence") })
        $out = & $bin @argv 2>&1 | Out-String
        $code = $LASTEXITCODE
        Write-Evidence $id "cli $($rest -join ' ') -> exit $code`n$out"
        $out.TrimEnd()
        exit $code
    }
    'mcp' {
        $r = Get-Run $id
        $method, $params = $rest
        $h = Get-Headers $id
        $first = Send-Mcp $r $init $h
        if ($first.StatusCode -ne 200) { throw "initialize failed: $($first.StatusCode)" }
        if ($first.Headers['Mcp-Session-Id']) { $h['Mcp-Session-Id'] = "$($first.Headers['Mcp-Session-Id'])" }
        $h['MCP-Protocol-Version'] = '2025-11-25'
        Send-Mcp $r @{ jsonrpc = '2.0'; method = 'notifications/initialized' } $h | Out-Null
        $body = @{ jsonrpc = '2.0'; id = 2; method = $method }
        if ($params) { $body.params = $params | ConvertFrom-Json -AsHashtable }
        $res = Send-Mcp $r $body $h
        $out = "HTTP $($res.StatusCode) $(Read-Mcp $res)"
        Write-Evidence $id "mcp $method $params -> $out"
        $out
    }
    'probe' {
        $r = Get-Run $id
        $good = Get-Headers $id
        $cases = [ordered]@{
            'valid token' = $good
            'no token'    = @{ Accept = $good.Accept }
            'wrong token' = @{ Accept = $good.Accept; Authorization = 'Bearer wrong' }
            'bad Origin'  = $good + @{ Origin = 'http://attacker.example' }
            'bad Host'    = $good + @{ Host = 'attacker.example' }
        }
        foreach ($c in $cases.GetEnumerator()) {
            $line = "probe $($c.Key) -> HTTP $((Send-Mcp $r $init $c.Value).StatusCode)"
            Write-Evidence $id $line
            $line
        }
    }
    'cleanup' {
        $r = Get-Run $id
        $dir = "$root/$id"
        $p = Get-Broker $r
        # Ending the broker also ends its backends (job object / process group).
        if ($p) { $p.Kill(); $p.WaitForExit(10000) | Out-Null }
        Copy-Item "$dir/state/config.toml" "$dir/evidence/config.toml"
        foreach ($d in 'logs', 'stats', 'debug') {
            if (Test-Path "$dir/state/$d") { Copy-Item "$dir/state/$d" "$dir/evidence/$d" -Recurse -Force }
        }
        # The redaction salt is a secret; it has no value as evidence.
        Remove-Item "$dir/evidence/debug/.salt" -Force -ErrorAction SilentlyContinue
        Write-Evidence $id 'cleanup: broker stopped, state removed'
        Start-Sleep -Milliseconds 500
        Remove-Item "$dir/state" -Recurse -Force
        "cleaned run=$id evidence=local/verify/$id/evidence"
    }
    default { throw "unknown action '$action' (launch, doctor, cli, mcp, probe, cleanup)" }
}
