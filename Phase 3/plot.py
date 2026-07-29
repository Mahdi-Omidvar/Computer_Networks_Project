"""
Phase 3 — Chart Generator
==========================
Reads results.json (produced by analyze.py) and generates:

  convergence_time.png  — Convergence Time vs N  (with ±1 std error bars)
  message_overhead.png  — Message Overhead vs N  (with ±1 std error bars)

Both charts include per-seed scatter points, a clean grid, and clear labels.

Usage:
    python plot.py
"""

import json
import sys
from pathlib import Path

# Use non-interactive Agg backend so the script works without a display
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.ticker as ticker

# ---------------------------------------------------------------------------
# Paths
# ---------------------------------------------------------------------------
SCRIPT_DIR   = Path(__file__).parent
RESULTS_FILE = SCRIPT_DIR / "results.json"


# ---------------------------------------------------------------------------
# Style helpers
# ---------------------------------------------------------------------------

COLORS = {
    "main":    "#2563EB",   # blue — main bar / line
    "scatter": "#93C5FD",   # light blue — individual seed points
    "error":   "#1E3A5F",   # dark — error bar caps
}

def _setup_ax(ax, title: str, xlabel: str, ylabel: str) -> None:
    """Apply a clean, consistent style to an axes."""
    ax.set_title(title, fontsize=14, fontweight="bold", pad=12)
    ax.set_xlabel(xlabel, fontsize=12)
    ax.set_ylabel(ylabel, fontsize=12)
    ax.grid(axis="y", linestyle="--", linewidth=0.7, alpha=0.7)
    ax.grid(axis="x", linestyle=":", linewidth=0.5, alpha=0.4)
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax.tick_params(labelsize=11)


# ---------------------------------------------------------------------------
# Chart 1 — Convergence Time vs N
# ---------------------------------------------------------------------------

def plot_convergence(aggregated: dict, per_exp: list[dict]) -> Path:
    Ns    = sorted(int(k.split("=")[1]) for k in aggregated)
    means = [aggregated[f"N={N}"]["convergence_ms"]["mean"] for N in Ns]
    stds  = [aggregated[f"N={N}"]["convergence_ms"]["std"]  for N in Ns]

    fig, ax = plt.subplots(figsize=(7, 5))

    # Bar chart
    x = list(range(len(Ns)))
    bars = ax.bar(x, means, yerr=stds, capsize=6, width=0.5,
                  color=COLORS["main"], alpha=0.85,
                  error_kw={"ecolor": COLORS["error"], "elinewidth": 1.8, "capthick": 1.8},
                  label="Mean ± 1 std dev")

    # Individual seed scatter points
    for i, N in enumerate(Ns):
        pts = [e["convergence_time_ms"] for e in per_exp if e["N"] == N]
        ax.scatter(
            [i] * len(pts), pts,
            color=COLORS["scatter"], edgecolors=COLORS["main"],
            linewidths=0.8, s=40, zorder=5, label="_nolegend_",
        )

    # Mean value annotations above bars
    for bar, mean, std in zip(bars, means, stds):
        ax.text(
            bar.get_x() + bar.get_width() / 2,
            bar.get_height() + std + max(means) * 0.02,
            f"{mean:.0f} ms",
            ha="center", va="bottom", fontsize=9, color=COLORS["error"],
        )

    ax.set_xticks(x)
    ax.set_xticklabels([f"N={N}" for N in Ns])
    ax.yaxis.set_major_formatter(ticker.FuncFormatter(lambda v, _: f"{v:.0f} ms"))

    _setup_ax(
        ax,
        title="Gossip Protocol — Convergence Time vs Network Size",
        xlabel="Network size (N nodes)",
        ylabel="Convergence time (ms)",
    )
    ax.legend(fontsize=10)

    plt.tight_layout()
    out = SCRIPT_DIR / "convergence_time.png"
    fig.savefig(out, dpi=150)
    plt.close(fig)
    print(f"Saved: {out}")
    return out


# ---------------------------------------------------------------------------
# Chart 2 — Message Overhead vs N
# ---------------------------------------------------------------------------

def plot_overhead(aggregated: dict, per_exp: list[dict]) -> Path:
    Ns    = sorted(int(k.split("=")[1]) for k in aggregated)
    means = [aggregated[f"N={N}"]["overhead"]["mean"] for N in Ns]
    stds  = [aggregated[f"N={N}"]["overhead"]["std"]  for N in Ns]

    fig, ax = plt.subplots(figsize=(7, 5))

    x = list(range(len(Ns)))
    bars = ax.bar(x, means, yerr=stds, capsize=6, width=0.5,
                  color="#16A34A", alpha=0.85,
                  error_kw={"ecolor": "#052e16", "elinewidth": 1.8, "capthick": 1.8},
                  label="Mean ± 1 std dev")

    # Scatter
    for i, N in enumerate(Ns):
        pts = [e["message_overhead"] for e in per_exp if e["N"] == N]
        ax.scatter(
            [i] * len(pts), pts,
            color="#86EFAC", edgecolors="#16A34A",
            linewidths=0.8, s=40, zorder=5, label="_nolegend_",
        )

    for bar, mean, std in zip(bars, means, stds):
        ax.text(
            bar.get_x() + bar.get_width() / 2,
            bar.get_height() + std + max(means) * 0.02,
            f"{mean:.0f}",
            ha="center", va="bottom", fontsize=9, color="#052e16",
        )

    ax.set_xticks(x)
    ax.set_xticklabels([f"N={N}" for N in Ns])
    ax.yaxis.set_major_formatter(ticker.FuncFormatter(lambda v, _: f"{v:,.0f}"))

    _setup_ax(
        ax,
        title="Gossip Protocol — Message Overhead vs Network Size",
        xlabel="Network size (N nodes)",
        ylabel="Total message count",
    )
    ax.legend(fontsize=10)

    plt.tight_layout()
    out = SCRIPT_DIR / "message_overhead.png"
    fig.savefig(out, dpi=150)
    plt.close(fig)
    print(f"Saved: {out}")
    return out


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main() -> None:
    if not RESULTS_FILE.exists():
        print(f"ERROR: {RESULTS_FILE} not found. Run analyze.py first.", file=sys.stderr)
        sys.exit(1)

    data = json.loads(RESULTS_FILE.read_text(encoding="utf-8"))
    aggregated = data["aggregated"]
    per_exp    = data["per_experiment"]

    if not aggregated:
        print("ERROR: results.json contains no aggregated data.", file=sys.stderr)
        sys.exit(1)

    plot_convergence(aggregated, per_exp)
    plot_overhead(aggregated, per_exp)
    print("Done. Charts saved to Phase 3/")


if __name__ == "__main__":
    main()
