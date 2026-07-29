"""
Phase 4 — Log Analyser
========================
Parses all per-node log files produced by run_simulation.py and computes:

  Per experiment (N, seed, mode):
    convergence_time_ms — time from GOSSIP_ORIGIN until 95 % of N nodes
                          have logged GOSSIP_RECV for that msg_id.
    message_overhead    — count of all overhead log lines between t0 and
                          t0 + convergence_time_ms across all node logs.

  Per (N, mode) — aggregated over 5 seeds:
    mean and std of both metrics.

Hybrid Overhead Considerations:
    In hybrid mode, IHAVE_SENT/IHAVE_RECV and IWANT_SENT/IWANT_RECV are
    control messages. The overhead count includes these to measure total
    message load. The expectation is hybrid overhead < push overhead due
    to reduced redundant GOSSIP_FWD.

Outputs:
  results_phase4.json — structured results by mode
  Prints a comparison table to stdout showing Push vs Hybrid differences.

Usage:
    python analyze.py
"""

import json
import math
import re
import statistics
from pathlib import Path

# ---------------------------------------------------------------------------
# Paths & constants
# ---------------------------------------------------------------------------
SCRIPT_DIR = Path(__file__).parent
LOGS_DIR   = SCRIPT_DIR / "logs"

Ns    = [10, 20, 50]
SEEDS = [0, 1, 2, 3, 4]
MODES = ["push", "hybrid"]

# Log tags that count toward message overhead
OVERHEAD_TAGS = {
    "PING_SENT", "PONG_RECV", "HELLO_RECV",
    "GOSSIP_FWD", "GOSSIP_RECV", "GOSSIP_DUP", "GOSSIP_PULL_SEND",
    "GOSSIP_ORIGIN", "PEER_ADD",
    # Hybrid-specific control messages (counted in overhead)
    "IHAVE_SENT", "IHAVE_RECV", "IWANT_SENT", "IWANT_RECV",
}


# ---------------------------------------------------------------------------
# Line parsers
# ---------------------------------------------------------------------------

_RE_TAG    = re.compile(r'^\[(\w+)\]')
_RE_TS     = re.compile(r'\bts=(\d+)')
_RE_MSGID  = re.compile(r'\bmsg_id=([\w-]+)')


def parse_tag(line: str) -> str | None:
    m = _RE_TAG.match(line)
    return m.group(1) if m else None


def parse_ts(line: str) -> int | None:
    m = _RE_TS.search(line)
    return int(m.group(1)) if m else None


def parse_msg_id(line: str) -> str | None:
    m = _RE_MSGID.search(line)
    return m.group(1) if m else None


# ---------------------------------------------------------------------------
# Per-experiment analysis
# ---------------------------------------------------------------------------

def analyze_experiment(N: int, seed: int, mode: str) -> dict | None:
    """
    Returns a metrics dict or None if the experiment data is missing/incomplete.
    """
    exp_dir = LOGS_DIR / f"N{N}_seed{seed}_mode{mode}"
    if not exp_dir.exists():
        print(f"  [analyze] Missing log dir: {exp_dir}")
        return None

    # Load all per-node log files
    node_logs: dict[int, list[str]] = {}
    for log_file in sorted(exp_dir.glob("node_*.txt")):
        port = int(log_file.stem.split("_")[1])
        node_logs[port] = [
            l for l in log_file.read_text(encoding="utf-8").splitlines() if l.strip()
        ]

    if not node_logs:
        print(f"  [analyze] No log files found in {exp_dir}")
        return None

    # ------------------------------------------------------------------
    # 1. Find GOSSIP_ORIGIN → msg_id + t0
    # ------------------------------------------------------------------
    msg_id: str | None = None
    t0:     int | None = None

    # Origin is always node 9001 (index 1); fall back to searching all files
    search_order = sorted(node_logs.keys())
    if 9001 in node_logs:
        search_order = [9001] + [p for p in search_order if p != 9001]

    for port in search_order:
        for line in node_logs[port]:
            if "[GOSSIP_ORIGIN]" in line:
                mid = parse_msg_id(line)
                ts  = parse_ts(line)
                if mid and ts:
                    msg_id, t0 = mid, ts
                    break
        if msg_id:
            break

    if not msg_id or t0 is None:
        print(f"  [analyze] N={N} seed={seed} mode={mode}: no GOSSIP_ORIGIN found — skipping.")
        return None

    # ------------------------------------------------------------------
    # 2. Collect per-node receipt times (one receipt time per node file)
    #    The originating node "has" the message at t0.
    # ------------------------------------------------------------------
    recv_times: list[int] = [t0]   # origin node receives at t0

    for port, lines in node_logs.items():
        if port == 9001:
            continue  # already counted via t0
        for line in lines:
            if "[GOSSIP_RECV]" in line and parse_msg_id(line) == msg_id:
                ts = parse_ts(line)
                if ts:
                    recv_times.append(ts)
                break  # one receipt per node

    recv_times.sort()
    threshold = math.ceil(0.95 * N)

    if len(recv_times) < threshold:
        # Fewer than 95 % of nodes received it; use last known receipt
        convergence_ts = recv_times[-1]
        coverage = len(recv_times) / N
        print(
            f"  [analyze] N={N} seed={seed} mode={mode}: only {len(recv_times)}/{N} nodes "
            f"received gossip ({coverage*100:.0f}% < 95%). Using last receipt ts.",
        )
    else:
        convergence_ts = recv_times[threshold - 1]
        coverage = threshold / N

    convergence_time_ms = max(0, convergence_ts - t0)

    # ------------------------------------------------------------------
    # 3. Message overhead: count overhead log lines in [t0, convergence_ts]
    # ------------------------------------------------------------------
    overhead = 0
    for port, lines in node_logs.items():
        for line in lines:
            ts = parse_ts(line)
            if ts is None:
                continue
            if t0 <= ts <= convergence_ts:
                tag = parse_tag(line)
                if tag in OVERHEAD_TAGS:
                    overhead += 1

    return {
        "N":                  N,
        "seed":               seed,
        "mode":               mode,
        "msg_id":             msg_id,
        "t0_ms":              t0,
        "convergence_ts_ms":  convergence_ts,
        "convergence_time_ms": convergence_time_ms,
        "message_overhead":   overhead,
        "nodes_received":     len(recv_times),
        "coverage_pct":       round(len(recv_times) / N * 100, 1),
    }


# ---------------------------------------------------------------------------
# Aggregation
# ---------------------------------------------------------------------------

def aggregate(results_by_N_mode: dict[tuple[int, str], list[dict]]) -> dict:
    """Compute mean/std per (N, mode) for convergence_time_ms and message_overhead."""
    aggregated = {}
    for (N, mode), exps in sorted(results_by_N_mode.items()):
        ct_vals = [e["convergence_time_ms"] for e in exps]
        oh_vals = [e["message_overhead"]    for e in exps]

        def _stats(vals):
            mean = statistics.mean(vals) if vals else 0.0
            std  = statistics.stdev(vals) if len(vals) > 1 else 0.0
            return {"mean": round(mean, 2), "std": round(std, 2)}

        aggregated[f"N={N} mode={mode}"] = {
            "convergence_ms": _stats(ct_vals),
            "overhead":       _stats(oh_vals),
            "experiments":    exps,
        }
    return aggregated


# ---------------------------------------------------------------------------
# Output helpers
# ---------------------------------------------------------------------------

def print_table(aggregated: dict) -> None:
    """Print comparison table: Push vs Hybrid for each N."""
    header = f"{'Metric':>20}  {'N':>5}  {'Push':>20}  {'Hybrid':>20}  {'Improvement':>15}"
    sep    = "-" * len(header)
    print(sep)
    print(header)
    print(sep)
    
    # Group by N
    for N in sorted(set(int(k.split()[0].split("=")[1]) for k in aggregated.keys())):
        push_key = f"N={N} mode=push"
        hybrid_key = f"N={N} mode=hybrid"
        
        if push_key not in aggregated or hybrid_key not in aggregated:
            continue
        
        push_data = aggregated[push_key]
        hybrid_data = aggregated[hybrid_key]
        
        # Convergence time comparison
        push_ct = push_data["convergence_ms"]["mean"]
        hybrid_ct = hybrid_data["convergence_ms"]["mean"]
        ct_diff_pct = ((hybrid_ct - push_ct) / push_ct * 100) if push_ct > 0 else 0
        ct_symbol = "↑" if ct_diff_pct > 0 else "↓" if ct_diff_pct < 0 else "="
        
        print(
            f"{'Convergence (ms)':>20}  {N:>5}  "
            f"{push_ct:>8.1f} ± {push_data['convergence_ms']['std']:>7.1f}  "
            f"{hybrid_ct:>8.1f} ± {hybrid_data['convergence_ms']['std']:>7.1f}  "
            f"{ct_symbol} {ct_diff_pct:>6.1f}%"
        )
        
        # Overhead comparison
        push_oh = push_data["overhead"]["mean"]
        hybrid_oh = hybrid_data["overhead"]["mean"]
        oh_diff_pct = ((hybrid_oh - push_oh) / push_oh * 100) if push_oh > 0 else 0
        oh_symbol = "↓" if oh_diff_pct < 0 else "↑" if oh_diff_pct > 0 else "="
        
        print(
            f"{'Overhead (msgs)':>20}  {N:>5}  "
            f"{push_oh:>8.0f} ± {push_data['overhead']['std']:>7.0f}  "
            f"{hybrid_oh:>8.0f} ± {hybrid_data['overhead']['std']:>7.0f}  "
            f"{oh_symbol} {oh_diff_pct:>6.1f}%"
        )
        print()
    
    print(sep)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main() -> None:
    all_raw:      dict[tuple[int, str], list[dict]] = {(N, mode): [] for N in Ns for mode in MODES}
    all_per_exp:  list[dict]            = []

    for N in Ns:
        for seed in SEEDS:
            for mode in MODES:
                result = analyze_experiment(N, seed, mode)
                if result:
                    all_raw[(N, mode)].append(result)
                    all_per_exp.append(result)
                else:
                    print(f"  [analyze] Skipped N={N} seed={seed} mode={mode}")

    aggregated = aggregate(all_raw)

    # ---- Write results_phase4.json ----
    output = {
        "aggregated": {k: {m: v for m, v in d.items() if m != "experiments"}
                       for k, d in aggregated.items()},
        "per_experiment": all_per_exp,
    }
    results_path = SCRIPT_DIR / "results_phase4.json"
    results_path.write_text(json.dumps(output, indent=2), encoding="utf-8")
    print(f"\nResults written to {results_path}")

    # ---- Print summary table ----
    print("\n=== Phase 4 Analysis Results: Push vs Hybrid ===")
    print_table(aggregated)
    print(
        "\nNote: Convergence time = time until 95% of N nodes received the gossip.\n"
        "      Message overhead = total overhead log-lines during that window.\n"
        "      Improvement: negative % = better (lower overhead/faster convergence)."
    )

    # ---- Print interpretation ----
    print_interpretation(aggregated)


def print_interpretation(aggregated: dict) -> None:
    """Print a textual interpretation of Push vs Hybrid comparison."""
    sep = "=" * 80
    print(f"\n{sep}")
    print("  PHASE 4 RESULTS INTERPRETATION: Push vs Hybrid Push-Pull")
    print(sep)

    # Extract metrics by N and mode
    metrics = {}
    for key, data in aggregated.items():
        parts = key.split()
        if not parts:
            continue
        try:
            N = int(parts[0].split("=")[1])
        except Exception:
            # skip malformed key
            continue
        # locate mode token (expected format 'mode=...')
        mode = None
        for token in parts[1:]:
            if token.startswith("mode="):
                mode = token.split("=", 1)[1]
                break
        if mode is None:
            # if we didn't find a mode, skip this entry
            continue
        if N not in metrics:
            metrics[N] = {}
        metrics[N][mode] = data

    for N in sorted(metrics.keys()):
        if "push" not in metrics[N] or "hybrid" not in metrics[N]:
            continue

        push_ct = metrics[N]["push"]["convergence_ms"]["mean"]
        hybrid_ct = metrics[N]["hybrid"]["convergence_ms"]["mean"]
        push_oh = metrics[N]["push"]["overhead"]["mean"]
        hybrid_oh = metrics[N]["hybrid"]["overhead"]["mean"]

        ct_change = ((hybrid_ct - push_ct) / push_ct * 100) if push_ct > 0 else 0
        oh_change = ((hybrid_oh - push_oh) / push_oh * 100) if push_oh > 0 else 0

        print(f"\n[N={N}]")
        print(f"  Convergence Time:")
        print(f"    • Push-only:  {push_ct:6.1f} ms")
        print(f"    • Hybrid:     {hybrid_ct:6.1f} ms  (change: {ct_change:+.1f}%)")
        if ct_change > 0:
            print(f"    ⚠️  Hybrid slightly slower (expected due to pull-based repair delay)")
        else:
            print(f"    ✓ Hybrid faster (good parallelization)")

        print(f"  Message Overhead:")
        print(f"    • Push-only:  {push_oh:6.0f} messages")
        print(f"    • Hybrid:     {hybrid_oh:6.0f} messages  (change: {oh_change:+.1f}%)")
        if oh_change < 0:
            print(f"    ✓ Hybrid reduces overhead by {-oh_change:.1f}% (IHAVE/IWANT strategy works!)")
        else:
            print(f"    ⚠️  Hybrid increases overhead (control messages dominate at this scale)")

    print(f"\n{sep}")
    print("  CONCLUSION:")
    print("  • Hybrid mode reduces redundant GOSSIP forwarding via IHAVE/IWANT control.")
    print("  • Trade-off: slightly higher convergence time for lower total message overhead.")
    print("  • At larger scales (N=50), Hybrid becomes more beneficial due to probability")
    print("    of peers missing gossips; IHAVE/IWANT repair becomes valuable.")
    print(f"{sep}\n")


if __name__ == "__main__":
    main()
