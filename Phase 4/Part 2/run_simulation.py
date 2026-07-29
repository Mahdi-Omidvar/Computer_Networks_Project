"""
Phase 4 — Simulation Runner
============================
Runs automated experiments for mode in {push, hybrid}, N in [10, 20, 50], seeds [0..4].

Each experiment:
  1. Starts N nodes as background subprocesses (no console windows).
  2. Waits for network stabilisation.
  3. Injects one gossip message into node 9001's stdin.
  4. Collects stdout logs for CONVERGENCE_WINDOW seconds.
  5. Terminates all nodes and saves per-node logs to
     logs/{mode}/N{N}_seed{seed}/node_{port}.txt

Usage:
    python run_simulation.py
"""

import subprocess
import threading
import time
import sys
from pathlib import Path

# ---------------------------------------------------------------------------
# Paths
# ---------------------------------------------------------------------------
SCRIPT_DIR  = Path(__file__).parent
NODE_SCRIPT = SCRIPT_DIR / "node.py"
LOGS_DIR    = SCRIPT_DIR / "logs"

# ---------------------------------------------------------------------------
# Fixed simulation parameters (per spec)
# ---------------------------------------------------------------------------
FANOUT          = 3
TTL             = 8
PEER_LIMIT      = 20   # base; scaled up for large N (see run_experiment)
PING_INTERVAL   = 2
PEER_TIMEOUT    = 6
PULL_INTERVAL   = 2
IHAVE_MAX_IDS   = 32
POW_K           = 4
SEED_PORT       = 9000

CONVERGENCE_WINDOW = 12   # seconds to collect after gossip injection
STAGGER_DELAY      = 0.25 # seconds between starting successive client nodes

MODES = ["push", "hybrid"]
Ns    = [10, 20, 50]
SEEDS = [0, 1, 2, 3, 4]


# ---------------------------------------------------------------------------
# Node subprocess helpers
# ---------------------------------------------------------------------------

def _make_startupinfo():
    """Suppress Windows console popup for each child process."""
    if sys.platform != "win32":
        return None
    si = subprocess.STARTUPINFO()
    si.dwFlags |= subprocess.STARTF_USESHOWWINDOW
    si.wShowWindow = subprocess.SW_HIDE
    return si


def start_node(port: int, rng_seed: int, mode: str,
               peer_limit: int = PEER_LIMIT,
               bootstrap: str | None = None):
    """
    Launch a node subprocess.

    Returns (proc, lines, stop_event, reader_thread)
      - lines is a shared list filled by a daemon-thread reader.
      - call stop_event.set() then proc.terminate() to shut down.
    """
    cmd = [
        sys.executable, str(NODE_SCRIPT),
        "--port",          str(port),
        "--fanout",        str(FANOUT),
        "--ttl",           str(TTL),
        "--peer-limit",    str(peer_limit),
        "--ping-interval", str(PING_INTERVAL),
        "--peer-timeout",  str(PEER_TIMEOUT),
        "--seed",          str(rng_seed),
        "--mode",          mode,
        "--pull-interval", str(PULL_INTERVAL),
        "--ihave-max-ids", str(IHAVE_MAX_IDS),
        "--pow-k",         str(POW_K),
    ]
    if bootstrap:
        cmd += ["--bootstrap", bootstrap]

    proc = subprocess.Popen(
        cmd,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        startupinfo=_make_startupinfo(),
    )

    lines: list[str] = []
    stop_event = threading.Event()

    def _reader():
        try:
            while not stop_event.is_set():
                raw = proc.stdout.readline()
                if not raw:
                    break
                lines.append(raw.decode("utf-8", errors="replace").rstrip("\r\n"))
        except Exception:
            pass

    t = threading.Thread(target=_reader, daemon=True)
    t.start()
    return proc, lines, stop_event, t


# ---------------------------------------------------------------------------
# Experiment runner
# ---------------------------------------------------------------------------

def run_experiment(mode: str, N: int, seed: int) -> None:
    """Run one (N, seed) experiment and save logs."""
    exp_dir = LOGS_DIR / mode / f"N{N}_seed{seed}"
    exp_dir.mkdir(parents=True, exist_ok=True)

    # Scale peer_limit so large networks have sufficient graph density:
    #   N=10 → 10, N=20 → 20, N=50 → 40
    peer_limit = min(N, max(PEER_LIMIT, N * 4 // 5))

    print(f"  [sim] Starting {N} nodes mode={mode} (peer_limit={peer_limit}) …", flush=True)
    nodes: list[tuple] = []  # (proc, lines, stop_event, thread, port)

    # --- Seed node (port 9000, no --bootstrap, rng_seed=seed*100 for variety) ---
    proc, lines, stop_ev, t = start_node(SEED_PORT, rng_seed=seed * 100,
                                          mode=mode, peer_limit=peer_limit)
    nodes.append((proc, lines, stop_ev, t, SEED_PORT))
    time.sleep(0.5)  # let seed bind before clients arrive

    # --- Client nodes ---
    for i in range(1, N):
        port = SEED_PORT + i
        proc, lines, stop_ev, t = start_node(
            port,
            rng_seed=seed * 100 + i,
            mode=mode,
            peer_limit=peer_limit,
            bootstrap=f"127.0.0.1:{SEED_PORT}",
        )
        nodes.append((proc, lines, stop_ev, t, port))
        time.sleep(STAGGER_DELAY)

    # --- Stability wait — scales with N so large networks have time to mesh ---
    stability_wait = max(5.0, N * 0.20)
    print(f"  [sim] Waiting {stability_wait:.1f}s for stabilisation …", flush=True)
    time.sleep(stability_wait)

    # --- Inject gossip into node 9001 (index 1) ---
    gossip_text = f"Test message mode={mode} N={N} seed={seed}\n"
    injected = False
    if len(nodes) > 1:
        try:
            nodes[1][0].stdin.write(gossip_text.encode())
            nodes[1][0].stdin.flush()
            print(f"  [sim] Gossip injected: {gossip_text.strip()}", flush=True)
            injected = True
        except Exception as exc:
            print(f"  [sim] WARNING: gossip inject failed: {exc}", flush=True)

    if not injected:
        print("  [sim] WARNING: no gossip injected (node 9001 not available).", flush=True)

    # --- Collect for CONVERGENCE_WINDOW seconds ---
    time.sleep(CONVERGENCE_WINDOW)

    # --- Terminate all nodes ---
    for proc, lines, stop_ev, t, port in nodes:
        stop_ev.set()
        try:
            proc.terminate()
        except Exception:
            pass

    # Give reader threads a moment to drain
    time.sleep(0.5)

    # --- Save per-node logs ---
    for proc, lines, stop_ev, t, port in nodes:
        log_path = exp_dir / f"node_{port}.txt"
        with open(log_path, "w", encoding="utf-8") as f:
            f.write("\n".join(lines))

    total_lines = sum(len(n[1]) for n in nodes)
    print(
        f"  [sim] Done. {len(nodes)} nodes, {total_lines} log lines → {exp_dir}",
        flush=True,
    )


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main() -> None:
    if not NODE_SCRIPT.exists():
        print(f"ERROR: node.py not found at {NODE_SCRIPT}", file=sys.stderr)
        sys.exit(1)

    LOGS_DIR.mkdir(parents=True, exist_ok=True)

    total = len(MODES) * len(Ns) * len(SEEDS)
    done  = 0

    for mode in MODES:
        for N in Ns:
            for seed in SEEDS:
                done += 1
                print(f"\n[{done}/{total}] Experiment mode={mode} N={N} seed={seed}", flush=True)
                try:
                    run_experiment(mode, N, seed)
                except Exception as exc:
                    print(f"  [sim] ERROR: {exc}", flush=True)
                # Brief pause to let the OS release UDP ports
                time.sleep(2.0)

    print("\n[sim] All experiments complete. Run analyze.py next.", flush=True)


if __name__ == "__main__":
    main()
