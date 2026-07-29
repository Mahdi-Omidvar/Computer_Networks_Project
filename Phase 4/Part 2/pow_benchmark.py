"""
PoW benchmark for Phase 4/5 report.

Measures nonce-generation time for sha256(node_id || nonce) with different k.
Usage:
  python3 pow_benchmark.py --ks 2,3,4 --trials 5
"""

import argparse
import hashlib
import json
import statistics
import time
import uuid
from pathlib import Path


def mine_pow(node_id: str, k: int) -> tuple[int, str, int]:
    target = "0" * k
    nonce = 0
    attempts = 0
    while True:
        digest_hex = hashlib.sha256(f"{node_id}{nonce}".encode("utf-8")).hexdigest()
        attempts += 1
        if digest_hex.startswith(target):
            return nonce, digest_hex, attempts
        nonce += 1


def benchmark(k: int, trials: int) -> dict:
    durations_ms = []
    attempts_list = []
    for _ in range(trials):
        node_id = str(uuid.uuid4())
        t0 = time.time()
        _, _, attempts = mine_pow(node_id, k)
        dt_ms = (time.time() - t0) * 1000.0
        durations_ms.append(dt_ms)
        attempts_list.append(attempts)

    return {
        "k": k,
        "trials": trials,
        "mean_ms": statistics.mean(durations_ms),
        "std_ms": statistics.stdev(durations_ms) if len(durations_ms) > 1 else 0.0,
        "mean_attempts": statistics.mean(attempts_list),
    }


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Benchmark PoW generation time")
    p.add_argument("--ks", type=str, default="2,3,4",
                   help="Comma-separated difficulty values (default: 2,3,4)")
    p.add_argument("--trials", type=int, default=5,
                   help="Trials per k (default: 5)")
    p.add_argument("--json-out", type=str, default=None,
                   help="Optional path to write benchmark rows as JSON")
    p.add_argument("--plot-out", type=str, default=None,
                   help="Optional PNG path for a chart (pow_k vs mean_ms)")
    args = p.parse_args()
    if args.trials <= 0:
        p.error("--trials must be >= 1")
    return args


def write_json(rows: list[dict], path: str) -> None:
    out = {
        "generated_at_unix_ms": int(time.time() * 1000),
        "rows": rows,
    }
    Path(path).write_text(json.dumps(out, indent=2), encoding="utf-8")
    print(f"JSON written to {path}")


def write_plot(rows: list[dict], path: str) -> None:
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except Exception as exc:
        print(f"Plot skipped (matplotlib unavailable): {exc}")
        return

    xs = [r["k"] for r in rows]
    ys = [r["mean_ms"] for r in rows]
    yerr = [r["std_ms"] for r in rows]

    fig, ax = plt.subplots(figsize=(7, 4.2))
    ax.errorbar(xs, ys, yerr=yerr, fmt="o-", capsize=5, linewidth=2)
    ax.set_xlabel("pow_k")
    ax.set_ylabel("PoW generation time (ms)")
    ax.set_title("PoW Cost vs Difficulty")
    ax.grid(linestyle="--", linewidth=0.6, alpha=0.7)
    ax.set_xticks(xs)
    plt.tight_layout()
    fig.savefig(path, dpi=150)
    plt.close(fig)
    print(f"Plot written to {path}")


def main() -> None:
    args = parse_args()
    ks = [int(x.strip()) for x in args.ks.split(",") if x.strip()]
    if not ks:
        raise SystemExit("No k values provided")
    if any(k < 0 for k in ks):
        raise SystemExit("All k values must be >= 0")

    rows = [benchmark(k, args.trials) for k in ks]

    print("k | trials | mean_ms | std_ms | mean_attempts")
    print("--|--------|---------|--------|---------------")
    for r in rows:
        print(
            f"{r['k']} | {r['trials']} | {r['mean_ms']:.2f} | "
            f"{r['std_ms']:.2f} | {r['mean_attempts']:.1f}"
        )

    if args.json_out:
        write_json(rows, args.json_out)
    if args.plot_out:
        write_plot(rows, args.plot_out)


if __name__ == "__main__":
    main()
