#!/usr/bin/env bash
# run_demo.sh — Start a 10-node Gossip network on localhost for the Phase 2 demo.
#
# Usage:
#   chmod +x run_demo.sh
#   ./run_demo.sh
#
# Each node opens in its own gnome-terminal / xterm window (adjust TERM_CMD below).
# On macOS, replace TERM_CMD with: osascript -e 'tell app "Terminal" to do script ...'
# On Windows Git-Bash / WSL, replace with: start cmd /k python ...

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PYTHON="${PYTHON:-python3}"
NODE="$SCRIPT_DIR/node.py"

SEED_PORT=9000
NUM_EXTRA=9      # nodes on ports 9001-9009
FANOUT=3
TTL=8
PEER_LIMIT=20
PING_INTERVAL=2
PEER_TIMEOUT=6

# -------------------------------------------------------------------------
# Helper: open a new terminal window running a command.
# Adjust TERM_CMD for your OS / terminal emulator.
# -------------------------------------------------------------------------
open_terminal() {
    local title="$1"
    local cmd="$2"

    if command -v gnome-terminal &>/dev/null; then
        gnome-terminal --title="$title" -- bash -c "$cmd; exec bash"
    elif command -v xterm &>/dev/null; then
        xterm -title "$title" -e bash -c "$cmd; exec bash" &
    elif command -v osascript &>/dev/null; then
        # macOS Terminal
        osascript -e "tell application \"Terminal\" to do script \"$cmd\""
    elif command -v cmd.exe &>/dev/null; then
        # Windows (Git-Bash / WSL calling cmd.exe)
        cmd.exe /c start "\"$title\"" cmd /k "$cmd"
    else
        # Fallback: run in background, log to file
        local logfile="$SCRIPT_DIR/node_${title}.log"
        echo "[run_demo] No GUI terminal found. Running '$title' in background → $logfile"
        bash -c "$cmd" >"$logfile" 2>&1 &
    fi
}

# -------------------------------------------------------------------------
# 1. Start seed node (port 9000, no --bootstrap)
# -------------------------------------------------------------------------
SEED_CMD="$PYTHON $NODE --port $SEED_PORT \
    --fanout $FANOUT --ttl $TTL --peer-limit $PEER_LIMIT \
    --ping-interval $PING_INTERVAL --peer-timeout $PEER_TIMEOUT --seed 0"

echo "[run_demo] Starting seed node on port $SEED_PORT …"
open_terminal "gossip-seed-$SEED_PORT" "$SEED_CMD"

# Give the seed a moment to bind before clients try to connect
sleep 1

# -------------------------------------------------------------------------
# 2. Start 9 client nodes (ports 9001-9009)
# -------------------------------------------------------------------------
for i in $(seq 1 $NUM_EXTRA); do
    PORT=$((SEED_PORT + i))
    CLIENT_CMD="$PYTHON $NODE --port $PORT \
        --bootstrap 127.0.0.1:$SEED_PORT \
        --fanout $FANOUT --ttl $TTL --peer-limit $PEER_LIMIT \
        --ping-interval $PING_INTERVAL --peer-timeout $PEER_TIMEOUT --seed $i"

    echo "[run_demo] Starting node on port $PORT …"
    open_terminal "gossip-node-$PORT" "$CLIENT_CMD"
    sleep 0.3   # stagger slightly so the seed isn't overwhelmed
done

# -------------------------------------------------------------------------
# 3. Wait for the network to stabilize
# -------------------------------------------------------------------------
echo "[run_demo] Waiting 3 seconds for network to stabilize …"
sleep 3

# -------------------------------------------------------------------------
# 4. Instructions
# -------------------------------------------------------------------------
cat <<'EOF'

====================================================================
  DEMO READY — 10-node Gossip network running on localhost
====================================================================

  Seed:    127.0.0.1:9000  (no bootstrap)
  Clients: 127.0.0.1:9001 … 127.0.0.1:9009

  HOW TO TEST:
    1. Click on ANY node terminal window.
    2. Type a message, e.g.:   Hello from node 9001!
    3. Press Enter.
    4. Watch [GOSSIP_RECV] lines appear in all other node windows.

  SUCCESS CRITERION:
    At least 9 of the 10 nodes must log [GOSSIP_RECV] for the same msg_id.

  To stop all nodes, close their terminal windows or press Ctrl+C in each.
====================================================================
EOF
