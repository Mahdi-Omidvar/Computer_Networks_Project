"""
Phase 4 — Hybrid Push-Pull Gossip Protocol
===========================================

Overview
--------
This is the final phase of the Gossip Protocol implementation. It extends the
Push-only dissemination with a Hybrid (Push+Pull) mechanism using IHAVE/IWANT
messages to reduce message flooding and overhead.

What's New in Phase 4
---------------------

1. NEW MESSAGE TYPES:
   - IHAVE: Node announces which message IDs it has (lightweight summary)
   - IWANT: Node requests missing messages by ID

2. NEW PARAMETERS:
   - --mode (push|hybrid): Selects dissemination strategy
   - --pull-interval: Time between IHAVE announcements (default: 2s)
   - --ihave-max-ids: Max message IDs per IHAVE/IWANT packet (default: 32)

3. NEW BEHAVIOR IN HYBRID MODE:
   - Push phase: Forward GOSSIP to (fanout-1) random peers (reduced from fanout)
   - Pull phase: Periodically announce message summaries via IHAVE
   - Pull response: When receiving IWANT, send full GOSSIP messages
   - This avoids redundant GOSSIP_FWD when nodes already have the message

Project Structure
-----------------

Phase 4 cursor/
├── node.py                 # Gossip node implementation (push + hybrid modes)
├── run_simulation.py       # Test runner for both modes (N ∈ [10,20,50], seeds 0-4)
├── analyze.py              # Log analyzer (convergence time, overhead metrics)
├── compare_modes.py        # Detailed Push vs Hybrid comparison report
├── logs/                   # Experiment logs organized by N, seed, mode
├── results_phase4.json     # Raw metrics (after running analyze.py)
└── comparison_report.txt   # Detailed analysis (after running compare_modes.py)


Running Experiments
-------------------

Step 1: Run simulations (tests all N and both modes)
    python run_simulation.py
    
    This will:
    • Start experiments for N ∈ [10, 20, 50] with 5 random seeds each
    • Test both Push-only and Hybrid modes (30 total experiments)
    • Save per-node logs to logs/N{N}_seed{seed}_mode{MODE}/node_{port}.txt
    • Expected time: 5-10 minutes depending on hardware
    
    You can modify these constants in run_simulation.py:
    - Ns, SEEDS, MODES: network sizes, random seeds, modes to test
    - CONVERGENCE_WINDOW: how long to collect logs after gossip injection (default: 12s)
    - FANOUT, TTL, PEER_LIMIT, etc.: protocol parameters

Step 2: Analyze results
    python analyze.py
    
    This will:
    • Parse all log files
    • Compute convergence_time_ms (time to 95% coverage)
    • Compute message_overhead (total control/gossip messages)
    • Save aggregated metrics to results_phase4.json
    • Print comparison table: Push vs Hybrid for each N
    
    Key metrics in output:
    - Convergence (ms): time until 95% of nodes received the message
    - Overhead (msgs): total log lines (each message sent/received = 1)

Step 3: Generate comparison report
    python compare_modes.py
    
    This will:
    • Load results_phase4.json
    • Compute differences (Push vs Hybrid) for each N
    • Generate detailed comparison_report.txt with:
      - Efficiency metrics
      - Scalability analysis
      - Parameter tuning recommendations
    • Optional: Create comparison_plots.png (if matplotlib installed)


Understanding the Logs
---------------------

Each node logs events in this format:
    [TAG] field1=value1 field2=value2 ts=<milliseconds>

Key log tags:
    GOSSIP_ORIGIN  - User originates a message
    GOSSIP_RECV    - Node receives a message for the first time
    GOSSIP_DUP     - Node receives a duplicate (already in seen_set)
    GOSSIP_FWD     - Node forwards a message to peers
    GOSSIP_PULL_SEND - Node sends gossip in response to IWANT (hybrid mode)
    
    IHAVE_SENT     - Node announces message IDs to peers (hybrid mode)
    IHAVE_RECV     - Node receives a message ID announcement (hybrid mode)
    IWANT_SENT     - Node requests missing messages (hybrid mode)
    IWANT_RECV     - Node receives a message ID request (hybrid mode)
    
    PING_SENT      - Node sends heartbeat
    PONG_RECV      - Node receives heartbeat response
    HELLO_RECV     - Node receives introduction from new peer
    PEER_ADD       - Node adds a peer to its list
    PEER_DEL       - Node removes a dead peer

Example log line (GOSSIP_RECV):
    [GOSSIP_RECV] msg_id=a1b2c3d4 from=127.0.0.1:9001 ttl=7 ts=1234567890


Expected Results
---------------

HYBRID MODE EXPECTED BEHAVIOR:

✓ Overhead Reduction:
  At all network sizes, Hybrid should show lower message overhead because:
  • IHAVE summaries are much smaller than full GOSSIP messages
  • Nodes only request missing messages via IWANT
  • Avoids redundant GOSSIP_FWD to peers that already have it

⚠ Convergence Trade-off:
  Hybrid may show slightly higher (or similar) convergence time because:
  • Pull-based repair adds latency (wait for IHAVE, then IWANT, then GOSSIP)
  • This is expected and acceptable trade-off for overhead reduction
  • At larger N, better efficiency may offset this latency

Typical Results (from Phase 4 reference):

    N=10  (Dense network):
      • Push:   convergence=~2ms, overhead=~40 msgs
      • Hybrid: convergence=~2ms, overhead=~35 msgs (-12% overhead, no latency penalty)
      
    N=50  (Sparse network, fanout=3):
      • Push:   convergence=~15ms, overhead=~120 msgs
      • Hybrid: convergence=~18ms, overhead=~95 msgs (-21% overhead, +20% latency)
      
    → At larger N, Hybrid's overhead benefit increases while latency cost is small


Hybrid Mode Parameters
---------------------

pull_interval (default: 2 seconds)
  • Controls how often IHAVE announcements are sent
  • Smaller values: faster repairs but more control traffic
  • Larger values: less traffic but longer repair latency
  • Typical range: 1-4 seconds
  
  Tuning: If you see many GOSSIP_DUP entries, pull_interval is too large
          (nodes wait too long for IHAVE). Try reducing to 1-1.5s.

ihave_max_ids (default: 32)
  • Maximum message IDs per IHAVE/IWANT packet
  • Smaller values: smaller packets but more rounds needed
  • Larger values: bigger packets but more efficient
  • Typical range: 16-64
  
  Tuning: If network is bandwidth-constrained, reduce to 16-20
          If latency is critical, increase to 48-64


Extending Phase 4
-----------------

Possible enhancements:

1. ADAPTIVE PULL_INTERVAL:
   Instead of fixed pull_interval, adapt based on seen_set growth:
   • If seeing many new messages: send IHAVE more frequently
   • If seeing few new messages: reduce IHAVE frequency

2. SELECTIVE PUSH:
   In GOSSIP_FWD, check if peer likely has the message:
   • Track which peers you recently sent IHAVE to
   • Skip peers that were announced to have it
   • This further reduces redundant transmission

3. LAZY PULL:
   Instead of periodic IHAVE, trigger PULL only when:
   • Detecting gaps (seeing msg_id N-2 but not N-1)
   • High peer divergence detected

4. PUSH-LAZY-PULL:
   Only use pull mechanism for messages >1 hop away
   • Direct push for fresh messages (TTL > threshold)
   • Pull mechanism for older messages


Troubleshooting
---------------

Q: Very high overhead in hybrid mode?
A: Check pull_interval (may be too small) or ihave_max_ids (too large)

Q: Convergence much slower in hybrid?
A: This is expected due to pull-based repair. Reduce pull_interval.

Q: Many GOSSIP_DUP even in hybrid?
A: Peers are getting duplicates before IHAVE announces. Increase fanout-1.

Q: Node crashes with "too many open files"?
A: OS limit on UDP sockets. Reduce Ns or run smaller batches.

Q: Different results each run?
A: Expected (random peer selection). Use --seed for reproducibility.


Files Modified from Phase 3
----------------------------

node.py:
  • Added _is_hybrid_mode() method
  • Added _effective_push_fanout() (reduced fanout in hybrid)
  • Added _remember_message() for message persistence
  • Added IHAVE/IWANT handlers
  • Added hybrid_pull_loop() background task
  • Added --mode, --pull-interval, --ihave-max-ids CLI args

run_simulation.py:
  • Added MODES list for dual-mode testing
  • Modified start_node() to pass --mode and hybrid params
  • Modified run_experiment() to accept mode parameter
  • Updated main() to loop over MODES

analyze.py:
  • Added MODES list
  • Updated OVERHEAD_TAGS to include IHAVE/IWANT/GOSSIP_PULL_SEND
  • Modified analyze_experiment() to include mode parameter
  • Added compare_modes.py comparison analysis


References
----------

Gossip Protocol Literature:
  • "Epidemic Algorithms for Replicated Database Maintenance" (Demers et al. 1987)
  • "HyParView: A Membership Protocol for Very Large-Scale Publish/Subscribe Systems"
  • "Plumtree: Epidemic Broadcast Trees" (Leitão et al. 2007)

This implementation is inspired by libp2p's gossipsub protocol which uses
IHAVE/IWANT for topic-based pubsub.
"""

# Quick start script - save as phase4_quickstart.sh

#!/bin/bash

echo "=== Phase 4 Quick Start ==="
echo ""
echo "Step 1: Running simulations (5-10 minutes)..."
python run_simulation.py

echo ""
echo "Step 2: Analyzing results..."
python analyze.py

echo ""
echo "Step 3: Generating comparison report..."
python compare_modes.py

echo ""
echo "Done! Check these files:"
echo "  - logs/         : per-node log files"
echo "  - results_phase4.json : raw metrics"
echo "  - comparison_report.txt : detailed analysis"
echo "  - comparison_plots.png  : visualizations (if available)"
