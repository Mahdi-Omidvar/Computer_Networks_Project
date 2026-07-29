"""
Phase 4 — Detailed Comparison Analysis
=======================================
Generates detailed statistical comparison between Push-only and Hybrid modes.

Outputs:
  - comparison_report.txt: detailed analysis with tables and statistics
  - comparison_metrics.json: raw metrics for further analysis
  - Visualizations (if matplotlib available): convergence_comparison.png, overhead_comparison.png

Usage:
    python compare_modes.py
"""

import json
import statistics
from pathlib import Path
from typing import Dict, List, Tuple

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

SCRIPT_DIR = Path(__file__).parent
RESULTS_FILE = SCRIPT_DIR / "results_phase4.json"
REPORT_FILE = SCRIPT_DIR / "comparison_report.txt"
METRICS_FILE = SCRIPT_DIR / "comparison_metrics.json"

Ns = [10, 20, 50]
MODES = ["push", "hybrid"]


# ---------------------------------------------------------------------------
# Analysis Functions
# ---------------------------------------------------------------------------

def load_results() -> dict:
    """Load results from Phase 4 analysis."""
    if not RESULTS_FILE.exists():
        print(f"ERROR: {RESULTS_FILE} not found. Run analyze.py first.")
        return {}
    
    with open(RESULTS_FILE) as f:
        return json.load(f)


def extract_metrics_by_n_mode(data: dict) -> Dict[Tuple[int, str], Dict]:
    """Extract metrics organized by (N, mode)."""
    metrics = {}
    
    for key, value in data.get("aggregated", {}).items():
        # Parse key format: "N=10 mode=push". Be defensive in case a
        # malformed key slips through (similar issue fixed in analyze.py).
        parts = key.split()
        if len(parts) < 2:
            # nothing we can do with a completely unexpected string
            continue
        try:
            N = int(parts[0].split("=")[1])
        except (IndexError, ValueError):
            # skip invalid N format
            continue
        mode = None
        if len(parts) >= 3 and "=" in parts[2]:
            # safe split in case extra = appear later
            mode = parts[2].split("=", 1)[1]
        if not mode:
            # may be a bad key without mode token, ignore it
            continue
        metrics[(N, mode)] = value
    
    return metrics


def compute_differences(metrics: Dict[Tuple[int, str], Dict]) -> Dict[int, Dict]:
    """Compute differences between Push and Hybrid for each N."""
    differences = {}
    
    for N in Ns:
        push_key = (N, "push")
        hybrid_key = (N, "hybrid")
        
        if push_key not in metrics or hybrid_key not in metrics:
            continue
        
        push = metrics[push_key]
        hybrid = metrics[hybrid_key]
        
        push_ct = push["convergence_ms"]["mean"]
        hybrid_ct = hybrid["convergence_ms"]["mean"]
        push_oh = push["overhead"]["mean"]
        hybrid_oh = hybrid["overhead"]["mean"]
        
        ct_diff = hybrid_ct - push_ct
        oh_diff = hybrid_oh - push_oh
        ct_diff_pct = (ct_diff / push_ct * 100) if push_ct > 0 else 0
        oh_diff_pct = (oh_diff / push_oh * 100) if push_oh > 0 else 0
        
        differences[N] = {
            "push_convergence_ms": push_ct,
            "hybrid_convergence_ms": hybrid_ct,
            "convergence_diff_ms": ct_diff,
            "convergence_diff_pct": ct_diff_pct,
            "push_overhead": push_oh,
            "hybrid_overhead": hybrid_oh,
            "overhead_diff": oh_diff,
            "overhead_diff_pct": oh_diff_pct,
            "push_std_ct": push["convergence_ms"]["std"],
            "hybrid_std_ct": hybrid["convergence_ms"]["std"],
            "push_std_oh": push["overhead"]["std"],
            "hybrid_std_oh": hybrid["overhead"]["std"],
        }
    
    return differences


def generate_report(metrics: Dict, differences: Dict[int, Dict]) -> str:
    """Generate a detailed comparison report."""
    lines = []
    
    lines.append("=" * 90)
    lines.append("PHASE 4: GOSSIP PROTOCOL - PUSH vs HYBRID PUSH-PULL COMPARISON")
    lines.append("=" * 90)
    lines.append("")
    
    lines.append("EXECUTIVE SUMMARY")
    lines.append("-" * 90)
    lines.append("""
This report compares two message dissemination strategies:

1. PUSH-ONLY: Standard gossip - each node forwards messages to fanout random peers.
   - Pros: Fast convergence, simple implementation
   - Cons: Message flooding, redundant transmissions

2. HYBRID (Push+Pull): Adds lightweight IHAVE/IWANT control messages.
   - Pros: Reduces redundant transmissions, efficient repairs
   - Cons: Slightly higher latency, more complex logic

Expected behavior:
  • Overhead: Hybrid < Push (IHAVE/IWANT avoids redundant GOSSIP_FWD)
  • Convergence: Hybrid >= Push (pull-based repair adds latency)
  • At larger scales: benefit of Hybrid increases
""")
    lines.append("")
    
    # Detailed metrics table
    lines.append("DETAILED METRICS BY NETWORK SIZE")
    lines.append("-" * 90)
    lines.append("")
    
    for N in Ns:
        if N not in differences:
            continue
        
        diff = differences[N]
        lines.append(f"Network Size: N = {N} nodes")
        lines.append(f"  {'Metric':<35} {'Push-only':<20} {'Hybrid':<20} {'Diff':<15}")
        lines.append("  " + "-" * 88)
        
        ct_push = diff["push_convergence_ms"]
        ct_hybrid = diff["hybrid_convergence_ms"]
        ct_delta = diff["convergence_diff_ms"]
        ct_pct = diff["convergence_diff_pct"]
        lines.append(
            f"  {'Convergence Time (ms)':<35} "
            f"{ct_push:>7.1f} ± {diff['push_std_ct']:>5.1f}  "
            f"{ct_hybrid:>7.1f} ± {diff['hybrid_std_ct']:>5.1f}  "
            f"{ct_delta:>+7.1f} ({ct_pct:>+6.1f}%)"
        )
        
        oh_push = diff["push_overhead"]
        oh_hybrid = diff["hybrid_overhead"]
        oh_delta = diff["overhead_diff"]
        oh_pct = diff["overhead_diff_pct"]
        lines.append(
            f"  {'Message Overhead (count)':<35} "
            f"{oh_push:>7.0f} ± {diff['push_std_oh']:>5.0f}  "
            f"{oh_hybrid:>7.0f} ± {diff['hybrid_std_oh']:>5.0f}  "
            f"{oh_delta:>+7.0f} ({oh_pct:>+6.1f}%)"
        )
        
        # Efficiency ratio
        if oh_push > 0:
            efficiency = (oh_push - oh_hybrid) / oh_push * 100
            lines.append(f"  {'Overhead Reduction':<35} {efficiency:>45.1f}%")
        
        # Coverage
        push_key = (N, "push")
        hybrid_key = (N, "hybrid")
        if push_key in metrics and hybrid_key in metrics:
            # Would need to extract from aggregated - for now, skip
            pass
        
        lines.append("")
    
    # Analysis by network size
    lines.append("ANALYSIS BY NETWORK SIZE")
    lines.append("-" * 90)
    lines.append("")
    
    for N in sorted(differences.keys()):
        diff = differences[N]
        ct_pct = diff["convergence_diff_pct"]
        oh_pct = diff["overhead_diff_pct"]
        
        lines.append(f"N = {N}:")
        
        if ct_pct < 0:
            lines.append(f"  ✓ Convergence: Hybrid is {-ct_pct:.1f}% FASTER")
        elif ct_pct > 2:
            lines.append(f"  ⚠ Convergence: Hybrid is {ct_pct:.1f}% SLOWER (expected for pull-based repair)")
        else:
            lines.append(f"  ≈ Convergence: Hybrid is {ct_pct:.1f}% similar")
        
        if oh_pct < -5:
            lines.append(f"  ✓ Overhead: Hybrid reduces messages by {-oh_pct:.1f}% (GOOD!)")
        elif oh_pct > 5:
            lines.append(f"  ⚠ Overhead: Hybrid increases messages by {oh_pct:.1f}%")
        else:
            lines.append(f"  ≈ Overhead: Hybrid is {oh_pct:.1f}% similar")
        
        lines.append("")
    
    # Scalability analysis
    lines.append("SCALABILITY ANALYSIS")
    lines.append("-" * 90)
    lines.append("")
    
    if 10 in differences and 50 in differences:
        push_growth_ct = differences[50]["push_convergence_ms"] / differences[10]["push_convergence_ms"]
        hybrid_growth_ct = differences[50]["hybrid_convergence_ms"] / differences[10]["hybrid_convergence_ms"]
        push_growth_oh = differences[50]["push_overhead"] / differences[10]["push_overhead"]
        hybrid_growth_oh = differences[50]["hybrid_overhead"] / differences[10]["hybrid_overhead"]
        
        lines.append("Growth factors (N=10 → N=50):")
        lines.append(f"  Convergence Time:")
        lines.append(f"    • Push-only:  {push_growth_ct:.2f}x")
        lines.append(f"    • Hybrid:     {hybrid_growth_ct:.2f}x")
        lines.append(f"  Message Overhead:")
        lines.append(f"    • Push-only:  {push_growth_oh:.2f}x")
        lines.append(f"    • Hybrid:     {hybrid_growth_oh:.2f}x")
        lines.append("")
        
        lines.append("Interpretation:")
        if push_growth_oh > hybrid_growth_oh:
            lines.append(f"  ✓ Hybrid scales better: overhead grows {hybrid_growth_oh:.2f}x vs {push_growth_oh:.2f}x (push)")
            lines.append("    This suggests IHAVE/IWANT become increasingly valuable at larger scales.")
        else:
            lines.append(f"  ⚠ Push scales better in this scenario (overhead grows slower)")
    
    lines.append("")
    
    # Recommendations
    lines.append("RECOMMENDATIONS")
    lines.append("-" * 90)
    lines.append("")
    lines.append("When to use PUSH-ONLY:")
    lines.append("  • Small, dense networks (N < 20) where fanout covers most peers")
    lines.append("  • Latency-critical applications where convergence speed is paramount")
    lines.append("  • Simple implementations preferred over optimization")
    lines.append("")
    lines.append("When to use HYBRID (Push+Pull):")
    lines.append("  • Medium to large networks (N > 20) where probabilistic delivery is common")
    lines.append("  • Bandwidth-constrained networks where overhead matters")
    lines.append("  • Applications tolerating slightly higher latency for lower bandwidth")
    lines.append("  • Heterogeneous networks where some peers may miss gossips")
    lines.append("")
    
    # Parameter tuning
    lines.append("PARAMETER TUNING GUIDE")
    lines.append("-" * 90)
    lines.append("")
    lines.append("For HYBRID mode:")
    lines.append("  • pull_interval: Controls IHAVE announcement frequency")
    lines.append("    - Smaller values (1s): faster repairs, more control messages")
    lines.append("    - Larger values (4s): fewer messages, longer repair latency")
    lines.append("    - Current: 2s (balanced)")
    lines.append("")
    lines.append("  • ihave_max_ids: Limits IHAVE/IWANT payload size")
    lines.append("    - Smaller values (16): smaller packets, more IHAVE rounds needed")
    lines.append("    - Larger values (64): fewer rounds, bigger packets")
    lines.append("    - Current: 32 (reasonable for most networks)")
    lines.append("")
    
    lines.append("=" * 90)
    
    return "\n".join(lines)


def save_metrics(differences: Dict[int, Dict]) -> None:
    """Save metrics to JSON for further analysis."""
    output = {
        "comparison": differences,
        "analysis_timestamp": str(Path(RESULTS_FILE).stat().st_mtime),
    }
    with open(METRICS_FILE, "w") as f:
        json.dump(output, f, indent=2)
    print(f"Metrics saved to {METRICS_FILE}")


def try_plot_comparison(metrics: Dict[Tuple[int, str], Dict], differences: Dict[int, Dict]) -> None:
    """Try to create visualization plots (requires matplotlib)."""
    try:
        import matplotlib.pyplot as plt
        import numpy as np
    except ImportError:
        print("matplotlib not available - skipping plots")
        return
    
    Ns_sorted = sorted(differences.keys())
    
    # Convergence time comparison
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(14, 5))
    
    push_ct = [differences[N]["push_convergence_ms"] for N in Ns_sorted]
    hybrid_ct = [differences[N]["hybrid_convergence_ms"] for N in Ns_sorted]
    push_ct_std = [differences[N]["push_std_ct"] for N in Ns_sorted]
    hybrid_ct_std = [differences[N]["hybrid_std_ct"] for N in Ns_sorted]
    
    x = np.arange(len(Ns_sorted))
    width = 0.35
    
    ax1.bar(x - width/2, push_ct, width, label="Push-only", yerr=push_ct_std, capsize=5)
    ax1.bar(x + width/2, hybrid_ct, width, label="Hybrid", yerr=hybrid_ct_std, capsize=5)
    ax1.set_xlabel("Network Size (N)")
    ax1.set_ylabel("Convergence Time (ms)")
    ax1.set_title("Convergence Time Comparison")
    ax1.set_xticks(x)
    ax1.set_xticklabels(Ns_sorted)
    ax1.legend()
    ax1.grid(axis="y", alpha=0.3)
    
    # Overhead comparison
    push_oh = [differences[N]["push_overhead"] for N in Ns_sorted]
    hybrid_oh = [differences[N]["hybrid_overhead"] for N in Ns_sorted]
    push_oh_std = [differences[N]["push_std_oh"] for N in Ns_sorted]
    hybrid_oh_std = [differences[N]["hybrid_std_oh"] for N in Ns_sorted]
    
    ax2.bar(x - width/2, push_oh, width, label="Push-only", yerr=push_oh_std, capsize=5)
    ax2.bar(x + width/2, hybrid_oh, width, label="Hybrid", yerr=hybrid_oh_std, capsize=5)
    ax2.set_xlabel("Network Size (N)")
    ax2.set_ylabel("Message Overhead (count)")
    ax2.set_title("Message Overhead Comparison")
    ax2.set_xticks(x)
    ax2.set_xticklabels(Ns_sorted)
    ax2.legend()
    ax2.grid(axis="y", alpha=0.3)
    
    plt.tight_layout()
    plot_file = SCRIPT_DIR / "comparison_plots.png"
    plt.savefig(plot_file, dpi=150, bbox_inches="tight")
    print(f"Plots saved to {plot_file}")
    plt.close()


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main() -> None:
    print("Loading Phase 4 results...")
    data = load_results()
    if not data:
        return
    
    print("Extracting metrics...")
    metrics = extract_metrics_by_n_mode(data)
    
    print("Computing differences...")
    differences = compute_differences(metrics)
    
    print("Generating report...")
    report = generate_report(metrics, differences)
    
    print("Saving report...")
    with open(REPORT_FILE, "w") as f:
        f.write(report)
    print(f"Report saved to {REPORT_FILE}")
    
    print("Saving metrics...")
    save_metrics(differences)
    
    print("Creating visualizations...")
    try_plot_comparison(metrics, differences)
    
    print("\n" + report)


if __name__ == "__main__":
    main()
