# Computer Networks Project — Gossip Protocol

Design, implementation, and analysis of a **Gossip** protocol for information dissemination in Peer-to-Peer networks, built as the project for the Computer Networks course (Course No. 40443).

- **Instructor:** Dr. Amirmehdi Sadeghzadeh
- **Semester:** Fall 1404
- **Team:** Mohammad Mahdi Omidvar — Ali Nematdoost

---

## Overview

Gossip protocols are a family of information-dissemination methods for large, decentralized networks, inspired by how news spreads through a community: instead of sending a message to every node, each node forwards it to only a limited number of (typically random) neighbors, and this process repeats until the message propagates through the network cheaply and scalably.

This project was built in 5 phases: protocol design on paper, implementation over UDP with JSON, simulation and statistical performance analysis, two supplementary features (Hybrid Push-Pull and Sybil-attack resistance via Proof-of-Work), and finally documentation and a final report.

The implementation uses **Python 3** and **asyncio** over **UDP**, with messages exchanged in **JSON** format.

---

## Repository Structure

```
.
├── Phase 1/    → Protocol design (design doc + node architecture + message formats)
├── Phase 2/    → Core Gossip node implementation (node.py) + 10-node demo script
├── Phase 3/    → Automated simulation, statistical analysis, plots, and raw experiment logs
├── Phase 4/
│   ├── Part1/  → Supplementary feature 1: Hybrid Push-Pull (IHAVE/IWANT messages)
│   └── Part 2/ → Supplementary feature 2: Sybil-attack resistance via Proof-of-Work
└── Phase 5/    → Final PDF report (design, implementation, plots, and full analysis)
```

### Phase 1 — Protocol Design
`Phase 1/phase1_gossip_design.md` (and the `.docx` version) defines the full protocol specification prior to implementation:
- Per-node internal state (`node_id`, `peer_list`, `seen_set`, `message_store`, `config`)
- Configurable parameters: `fanout`, `ttl`, `peer_limit`, `ping_interval`, `peer_timeout`, `seed`
- Message formats (`HELLO`, `GET_PEERS`, `PEERS_LIST`, `GOSSIP`, `PING`, `PONG`)
- Bootstrap logic, peer management (Least Recently Active eviction policy), and Gossip propagation logic
- The exact log format later parsed for statistical analysis in Phase 3

### Phase 2 — Implementation
`Phase 2/node.py` implements the Gossip node with asyncio: listening for incoming UDP messages, a periodic PING/PONG cycle for dead-peer detection, and reading user terminal input to originate a new Gossip message — all running concurrently.

```bash
# Start the seed node
python3 node.py --port 9000 --fanout 3 --ttl 8 --peer-limit 20 \
                 --ping-interval 2 --peer-timeout 6 --seed 0

# Start subsequent nodes, bootstrapping off the seed node
python3 node.py --port 9001 --bootstrap 127.0.0.1:9000 \
                 --fanout 3 --ttl 8 --peer-limit 20 \
                 --ping-interval 2 --peer-timeout 6 --seed 1
```

To automatically launch a 10-node network on localhost:
```bash
chmod +x run_demo.sh && ./run_demo.sh     # Linux/macOS
# or
./run_demo.ps1                            # Windows (PowerShell)
```

### Phase 3 — Simulation & Performance Analysis
`Phase 3/run_simulation.py` automatically runs networks of size N ∈ {10, 20, 50} (each at least 5 times with a different seed), injects a Gossip message, and saves each node's output logs under `logs/`. `analyze.py` then computes **convergence time (time to reach 95% node coverage)** and **message overhead** from the logs and reports them in `results.json`.

`param_sweep.py` separately studies the effect of varying `fanout`, `ttl`, and `peer_limit` (results in `sweep_fanout.json`, `sweep_ttl.json`, `sweep_peer_limit.json`).

Generated plots: `convergence_time.png`, `message_overhead.png`, `param_fanout.png`, `param_ttl.png`, `param_peer_limit.png`

**Results summary (N=10/20/50, fanout=3, ttl=8):**

| N | Convergence time (mean ± std) | Message overhead (mean ± std) |
|---|---|---|
| 10 | 2.6 ± 1.14 ms | 35 ± 8.75 |
| 20 | 3.2 ± 1.1 ms | 68.2 ± 14.92 |
| 50 | 6.8 ± 0.84 ms | 186 ± 7.68 |

### Phase 4 — Supplementary Features

**Part1 — Hybrid Push-Pull:** `IHAVE` (announcing a summary of seen message IDs) and `IWANT` (requesting missing messages) were added to the protocol to reduce redundant-forwarding overhead compared to pure Push. `compare_modes.py` compares **Push-only** and **Hybrid** modes in terms of overhead and convergence.

**Part 2 — Sybil resistance via Proof-of-Work:** Every new node must find a `nonce` such that `SHA256(node_id || nonce)` begins with `k_pow` leading zero bits before it can join. `pow_benchmark.py` measures nonce-generation time for several values of `k`.

Final chosen value: **`k_pow = 4`** — mean nonce-generation time ≈ 24.1 ms (std ≈ 14.7 ms), mean ≈ 34,839 hash attempts. This value was chosen as a balance between deterring Sybil-style attacks and keeping join latency acceptable for legitimate nodes (plot in `pow_benchmark.png`).

### Phase 5 — Documentation
`Phase 5/Report.pdf` is the complete final project report, covering design, implementation details, statistical analysis plots, and the analytical questions for each phase.

---

## Requirements

- Python 3.10+
- Python standard library only (`asyncio`, `json`, `hashlib`, ...) — no external dependencies for the core protocol
- For plotting in Phases 3 and 4: `matplotlib`

```bash
pip install matplotlib
```
