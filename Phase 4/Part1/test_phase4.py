#!/usr/bin/env python3
"""
Phase 4 — Quick Test / Verification Script
===========================================

Runs a minimal test to verify both Push and Hybrid modes work correctly.
Tests with just N=3 nodes for fast feedback.

Usage:
    python test_phase4.py
"""

import subprocess
import threading
import time
import sys
import json
from pathlib import Path

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------

SCRIPT_DIR = Path(__file__).parent
NODE_SCRIPT = SCRIPT_DIR / "node.py"
TEST_LOGS_DIR = SCRIPT_DIR / "test_logs"

FANOUT = 2
TTL = 4
PEER_LIMIT = 10
PING_INTERVAL = 1.0
PEER_TIMEOUT = 3.0
PULL_INTERVAL = 1.0
IHAVE_MAX_IDS = 16
SEED_PORT = 9000

N_NODES = 3  # Small test
CONVERGENCE_WINDOW = 5  # seconds


def log(msg: str) -> None:
    """Print with timestamp."""
    ts = time.strftime("%H:%M:%S")
    print(f"[{ts}] {msg}", flush=True)


def start_node(port: int, mode: str = "push", bootstrap: str | None = None):
    """Start a single node."""
    cmd = [
        sys.executable, str(NODE_SCRIPT),
        "--port", str(port),
        "--fanout", str(FANOUT),
        "--ttl", str(TTL),
        "--peer-limit", str(PEER_LIMIT),
        "--ping-interval", str(PING_INTERVAL),
        "--peer-timeout", str(PEER_TIMEOUT),
        "--seed", str(port),
        "--mode", mode,
    ]
    
    if mode == "hybrid":
        cmd += [
            "--pull-interval", str(PULL_INTERVAL),
            "--ihave-max-ids", str(IHAVE_MAX_IDS),
        ]
    
    if bootstrap:
        cmd += ["--bootstrap", bootstrap]
    
    lines = []
    stop_event = threading.Event()
    
    proc = subprocess.Popen(
        cmd,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    )
    
    def reader():
        try:
            while not stop_event.is_set():
                raw = proc.stdout.readline()
                if not raw:
                    break
                line = raw.decode("utf-8", errors="replace").rstrip()
                lines.append(line)
        except:
            pass
    
    t = threading.Thread(target=reader, daemon=True)
    t.start()
    
    return proc, lines, stop_event


def run_test(mode: str):
    """Run a test with given mode."""
    log(f"\n{'='*60}")
    log(f"Testing Mode: {mode.upper()}")
    log(f"{'='*60}")
    
    test_dir = TEST_LOGS_DIR / mode
    test_dir.mkdir(parents=True, exist_ok=True)
    
    nodes = []
    
    # Start seed
    log(f"Starting seed node (port {SEED_PORT}, mode={mode})...")
    proc, lines, stop_ev = start_node(SEED_PORT, mode=mode)
    nodes.append((proc, lines, stop_ev, SEED_PORT))
    time.sleep(0.5)
    
    # Start clients
    for i in range(1, N_NODES):
        port = SEED_PORT + i
        log(f"Starting client node (port {port}, mode={mode})...")
        proc, lines, stop_ev = start_node(
            port,
            mode=mode,
            bootstrap=f"127.0.0.1:{SEED_PORT}"
        )
        nodes.append((proc, lines, stop_ev, port))
        time.sleep(0.25)
    
    # Wait for stabilization
    log("Waiting for network stabilization...")
    time.sleep(2.0)
    
    # Inject gossip
    log("Injecting gossip message...")
    msg = f"Test {mode} mode\n"
    nodes[1][0].stdin.write(msg.encode())
    nodes[1][0].stdin.flush()
    
    # Collect
    log(f"Collecting logs for {CONVERGENCE_WINDOW} seconds...")
    time.sleep(CONVERGENCE_WINDOW)
    
    # Shutdown
    log("Shutting down nodes...")
    for proc, lines, stop_ev, port in nodes:
        stop_ev.set()
        try:
            proc.terminate()
            proc.wait(timeout=1)
        except:
            pass
    
    # Save logs
    log("Saving logs...")
    for proc, lines, stop_ev, port in nodes:
        log_path = test_dir / f"node_{port}.txt"
        with open(log_path, "w") as f:
            f.write("\n".join(lines))
    
    # Analyze
    log("Analyzing results...")
    all_lines = "\n".join(l for _, lines, _, _ in nodes for l in lines)
    
    gossip_origins = all_lines.count("[GOSSIP_ORIGIN]")
    gossip_recvs = all_lines.count("[GOSSIP_RECV]")
    gossip_dups = all_lines.count("[GOSSIP_DUP]")
    gossip_fwds = all_lines.count("[GOSSIP_FWD]")
    
    ihave_sents = all_lines.count("[IHAVE_SENT]")
    ihave_recvs = all_lines.count("[IHAVE_RECV]")
    iwant_sents = all_lines.count("[IWANT_SENT]")
    iwant_recvs = all_lines.count("[IWANT_RECV]")
    
    log(f"\n  Results for {mode.upper()} mode:")
    log(f"    GOSSIP_ORIGIN: {gossip_origins}")
    log(f"    GOSSIP_RECV:   {gossip_recvs}")
    log(f"    GOSSIP_DUP:    {gossip_dups}")
    log(f"    GOSSIP_FWD:    {gossip_fwds}")
    
    if mode == "hybrid":
        log(f"    IHAVE_SENT:    {ihave_sents}")
        log(f"    IHAVE_RECV:    {ihave_recvs}")
        log(f"    IWANT_SENT:    {iwant_sents}")
        log(f"    IWANT_RECV:    {iwant_recvs}")
    
    # Verify basic correctness
    success = gossip_origins >= 1 and gossip_recvs >= N_NODES - 1
    log(f"    Status: {'✓ PASS' if success else '✗ FAIL'}")
    
    return {
        "mode": mode,
        "gossip_origin": gossip_origins,
        "gossip_recv": gossip_recvs,
        "gossip_dup": gossip_dups,
        "gossip_fwd": gossip_fwds,
        "ihave_sent": ihave_sents,
        "ihave_recv": ihave_recvs,
        "iwant_sent": iwant_sents,
        "iwant_recv": iwant_recvs,
        "success": success,
    }


def main():
    log("Phase 4 Quick Test")
    log(f"Network size: N={N_NODES} nodes")
    log(f"Parameters: fanout={FANOUT}, ttl={TTL}, peer_limit={PEER_LIMIT}")
    
    if not NODE_SCRIPT.exists():
        log(f"ERROR: {NODE_SCRIPT} not found!")
        sys.exit(1)
    
    TEST_LOGS_DIR.mkdir(parents=True, exist_ok=True)
    
    results = []
    
    for mode in ["push", "hybrid"]:
        try:
            result = run_test(mode)
            results.append(result)
        except Exception as e:
            log(f"ERROR in {mode}: {e}")
            results.append({"mode": mode, "success": False, "error": str(e)})
    
    # Summary
    log(f"\n{'='*60}")
    log("TEST SUMMARY")
    log(f"{'='*60}")
    
    for result in results:
        status = "✓ PASS" if result.get("success") else "✗ FAIL"
        log(f"{result['mode'].upper():10} {status}")
    
    # Save results
    results_file = TEST_LOGS_DIR / "test_results.json"
    with open(results_file, "w") as f:
        json.dump(results, f, indent=2)
    log(f"\nResults saved to {results_file}")
    log(f"Logs saved to {TEST_LOGS_DIR}")
    
    all_passed = all(r.get("success", False) for r in results)
    log(f"\nOverall: {'✓ ALL TESTS PASSED' if all_passed else '✗ SOME TESTS FAILED'}")
    sys.exit(0 if all_passed else 1)


if __name__ == "__main__":
    main()
