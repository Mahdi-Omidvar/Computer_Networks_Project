# run_demo.ps1 — Start a 10-node Gossip network on localhost (Windows PowerShell)
#
# Usage:
#   .\run_demo.ps1
#
# Each node opens in its own Windows Terminal / PowerShell window.

$ErrorActionPreference = "Stop"

$ScriptDir  = Split-Path -Parent $MyInvocation.MyCommand.Definition
$NodeScript = Join-Path $ScriptDir "node.py"
$Python     = "python"

$SeedPort     = 9000
$NumExtra     = 9       # nodes on ports 9001-9009
$Fanout       = 3
$Ttl          = 8
$PeerLimit    = 20
$PingInterval = 2
$PeerTimeout  = 6

# -------------------------------------------------------------------------
# Helper: open a new PowerShell window running the given command string.
# $Command must use single-quoted paths so child PowerShell parses them correctly.
# -------------------------------------------------------------------------
function Open-NodeWindow {
    param(
        [string]$Title,
        [string]$Command
    )

    # Try Windows Terminal first, fall back to plain PowerShell window
    $wtAvailable = (Get-Command wt -ErrorAction SilentlyContinue) -ne $null

    if ($wtAvailable) {
        # Pass each argument as a separate array element to avoid re-parsing spaces
        $argList = @("new-tab", "--title", $Title, "--", "powershell", "-NoExit", "-Command", $Command)
        Start-Process wt -ArgumentList $argList
    } else {
        # Plain PowerShell window
        Start-Process powershell -ArgumentList @("-NoExit", "-Command", $Command) `
            -WindowStyle Normal
    }
}

# -------------------------------------------------------------------------
# 1. Start seed node (port 9000, no --bootstrap)
# Use single quotes around the script path so spaces are preserved in the child shell.
# -------------------------------------------------------------------------
$SeedCmd = "& '$Python' '$NodeScript' --port $SeedPort " +
           "--fanout $Fanout --ttl $Ttl --peer-limit $PeerLimit " +
           "--ping-interval $PingInterval --peer-timeout $PeerTimeout --seed 0"

Write-Host "[run_demo] Starting seed node on port $SeedPort ..." -ForegroundColor Cyan
Open-NodeWindow -Title "gossip-seed-$SeedPort" -Command $SeedCmd

# Give the seed a moment to bind before clients connect
Start-Sleep -Seconds 1

# -------------------------------------------------------------------------
# 2. Start 9 client nodes (ports 9001-9009)
# -------------------------------------------------------------------------
for ($i = 1; $i -le $NumExtra; $i++) {
    $Port = $SeedPort + $i
    $ClientCmd = "& '$Python' '$NodeScript' --port $Port " +
                 "--bootstrap 127.0.0.1:$SeedPort " +
                 "--fanout $Fanout --ttl $Ttl --peer-limit $PeerLimit " +
                 "--ping-interval $PingInterval --peer-timeout $PeerTimeout --seed $i"

    Write-Host "[run_demo] Starting node on port $Port ..." -ForegroundColor Cyan
    Open-NodeWindow -Title "gossip-node-$Port" -Command $ClientCmd
    Start-Sleep -Milliseconds 300   # stagger slightly
}

# -------------------------------------------------------------------------
# 3. Wait for network stabilisation
# -------------------------------------------------------------------------
Write-Host "[run_demo] Waiting 3 seconds for network to stabilize ..." -ForegroundColor Yellow
Start-Sleep -Seconds 3

# -------------------------------------------------------------------------
# 4. Instructions
# -------------------------------------------------------------------------
Write-Host ""
Write-Host "====================================================================" -ForegroundColor Green
Write-Host "  DEMO READY - 10-node Gossip network running on localhost" -ForegroundColor Green
Write-Host "====================================================================" -ForegroundColor Green
Write-Host ""
Write-Host "  Seed:    127.0.0.1:9000  (no bootstrap)"
Write-Host "  Clients: 127.0.0.1:9001 ... 127.0.0.1:9009"
Write-Host ""
Write-Host "  HOW TO TEST:"
Write-Host "    1. Click on ANY node terminal window."
Write-Host "    2. Type a message, e.g.:   Hello from node 9001!"
Write-Host "    3. Press Enter."
Write-Host "    4. Watch [GOSSIP_RECV] lines appear in all other node windows."
Write-Host ""
Write-Host "  SUCCESS CRITERION:"
Write-Host "    At least 9 of the 10 nodes must log [GOSSIP_RECV] for the same msg_id."
Write-Host ""
Write-Host "  To stop all nodes, close their windows or press Ctrl+C in each."
Write-Host "====================================================================" -ForegroundColor Green
