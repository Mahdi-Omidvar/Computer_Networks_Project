# Gossip Protocol — Phase 1 Design Specification

> **Context for Copilot:** This is the complete protocol design for Phase 2 implementation.  
> Transport: **UDP only**. Encoding: **JSON**. Language: your choice (Python recommended).  
> Every behavioral rule here must be implemented exactly as specified.

---

## 1. Node State

Each running node instance maintains:

```python
node = {
    "node_id":      str,   # UUID4, generated once at startup, independent of IP:Port
    "self_addr":    str,   # "127.0.0.1:<port>"
    "peer_list":    list,  # List of PeerEntry (capped at peer_limit)
    "seen_set":     set,   # Set of msg_id strings already processed
    "message_store": dict, # msg_id -> full GOSSIP message dict (for future IWANT responses)
    "config":       Config,
}

# PeerEntry structure:
peer_entry = {
    "node_id":      str,   # peer's UUID
    "addr":         str,   # "ip:port"
    "last_seen_ms": int,   # unix epoch ms of last PONG or valid message received
    "missed_pings": int,   # consecutive unanswered PINGs (remove peer when >= 3)
}
```

---

## 2. Configuration Parameters

All must be settable via CLI flags:

| Parameter | CLI Flag | Default | Description |
|---|---|---|---|
| `port` | `--port` | — | UDP port to listen on |
| `bootstrap` | `--bootstrap` | — | `ip:port` of seed node (omit if this node IS the seed) |
| `fanout` | `--fanout` | `3` | Peers to forward each GOSSIP to |
| `ttl` | `--ttl` | `8` | Initial TTL for new GOSSIP messages |
| `peer_limit` | `--peer-limit` | `20` | Max entries in peer_list |
| `ping_interval` | `--ping-interval` | `2` | Seconds between PING cycles |
| `peer_timeout` | `--peer-timeout` | `6` | Seconds before a peer is considered suspicious |
| `seed` | `--seed` | — | RNG seed for reproducible peer selection |

**Example launch:**
```bash
./node --port 8000 --bootstrap 127.0.0.1:9000 \
       --fanout 3 --ttl 8 --peer-limit 20 \
       --ping-interval 2 --peer-timeout 6 --seed 42
```

---

## 3. Message Format

All messages are JSON sent over UDP.

### 3.1 Envelope (all message types)

```json
{
  "version":      1,
  "msg_id":       "<uuid4>",
  "msg_type":     "HELLO | GET_PEERS | PEERS_LIST | GOSSIP | PING | PONG",
  "sender_id":    "<node-uuid>",
  "sender_addr":  "127.0.0.1:8000",
  "timestamp_ms": 1730000000000,
  "ttl":          8,
  "payload":      {}
}
```

> - `msg_id`: UUID4, unique per message. For GOSSIP it never changes as it propagates.
> - `ttl`: Only meaningful for GOSSIP. Set to `0` for all control messages.
> - `sender_id` / `sender_addr`: Always the **forwarding** node, not the origin.

---

### 3.2 Payloads

**HELLO** — introduce self, initiate connection
```json
{ "capabilities": ["udp", "json"] }
```

**GET_PEERS** — request neighbor list
```json
{ "max_peers": 20 }
```

**PEERS_LIST** — response to GET_PEERS
```json
{
  "peers": [
    { "node_id": "<uuid>", "addr": "127.0.0.1:8001" },
    { "node_id": "<uuid>", "addr": "127.0.0.1:8002" }
  ]
}
```

**GOSSIP** — application message to propagate
```json
{
  "topic":               "news",
  "data":                "Hello network!",
  "origin_id":           "<node-uuid>",
  "origin_timestamp_ms": 1730000000000
}
```
> `origin_id` + `origin_timestamp_ms` identify the creator. Never change these while forwarding.

**PING**
```json
{ "ping_id": "<uuid>", "seq": 17 }
```

**PONG**
```json
{ "ping_id": "<uuid>", "seq": 17 }
```

---

## 4. Protocol Logic

### 4.1 Bootstrap (joining the network)

Execute these steps sequentially on startup if `--bootstrap` is provided:

1. Send `HELLO` to seed node (`--bootstrap` address).
2. Send `GET_PEERS` to seed node (`max_peers = peer_limit`).
3. Receive `PEERS_LIST` → add each peer to `peer_list` up to `peer_limit`. Set `last_seen_ms = 0`, `missed_pings = 0`.
4. Send `HELLO` to each newly added peer.
5. Start background loops: PING cycle + peer refresh.

**Edge cases:**
- If no `PEERS_LIST` received within `peer_timeout` seconds → retry up to 3 times, then exit with error.
- If seed node is omitted (`--bootstrap` not set) → this node IS the seed. Start listening immediately with empty peer_list.
- Never add self to peer_list.

---

### 4.2 Peer Management (background loop, runs every `ping_interval` seconds)

```
every ping_interval seconds:
    targets = random_sample(peer_list, min(fanout, len(peer_list)))  # use seeded RNG
    for peer in targets:
        send PING to peer
        peer.missed_pings += 1

on PONG received from peer X:
    X.missed_pings = 0
    X.last_seen_ms = now_ms()

on any valid message received from peer X (any type):
    X.last_seen_ms = now_ms()   # also counts as liveness signal

if peer.missed_pings >= 3:
    remove peer from peer_list
    log [PEER_DEL]
```

**Peer replacement policy (when peer_list is full and a new peer must be added):**
- Evict the peer with the oldest `last_seen_ms` (**Least Recently Active**).
- Do not evict peers with `last_seen_ms` within the last `2 * ping_interval` seconds.

---

### 4.3 Gossip Propagation

#### On receiving a GOSSIP message:

```
1. msg_id = message["msg_id"]
2. if msg_id in seen_set:
       log [GOSSIP_DUP]
       discard → stop
3. seen_set.add(msg_id)
4. message_store[msg_id] = message
5. log [GOSSIP_RECV]
6. message["ttl"] -= 1
7. if message["ttl"] <= 0:
       stop (do not forward)
8. peers = random_sample(peer_list excluding sender, fanout)  # seeded RNG
9. for peer in peers:
       send GOSSIP (update sender_id, sender_addr to self; keep msg_id, payload, origin_* unchanged)
10. log [GOSSIP_FWD]
```

#### On user input (originating a new GOSSIP):

```
1. msg_id = new UUID4
2. seen_set.add(msg_id)          # prevent echo loop
3. message_store[msg_id] = msg
4. build envelope: ttl = config.ttl, origin_id = self.node_id, origin_timestamp_ms = now_ms()
5. peers = random_sample(peer_list, fanout)
6. send to each peer
7. log [GOSSIP_ORIGIN]
```

---

### 4.4 Message Reception Dispatch Table

| Received | Action | Response |
|---|---|---|
| `HELLO` | Add sender to peer_list (LRA eviction if full). Update `last_seen_ms`. | Optional: `HELLO` back |
| `GET_PEERS` | Collect up to `max_peers` live peers (exclude requester). | `PEERS_LIST` |
| `PEERS_LIST` | Add unknown peers to peer_list up to `peer_limit`. | `HELLO` to each new peer |
| `GOSSIP` | Dedup → store → decrement TTL → forward to fanout peers | Forward `GOSSIP` (if ttl > 0) |
| `PING` | Update `last_seen_ms` for sender. | `PONG` (mirror `ping_id`, `seq`) |
| `PONG` | Reset `missed_pings = 0`. Update `last_seen_ms`. | None |
| Invalid JSON | Log warning. Discard. | None — **must not crash** |

---

## 5. Concurrency Model

The node must do all of the following simultaneously:

- Listen for incoming UDP datagrams (main receive loop)
- Run periodic PING cycle (background timer)
- Accept user terminal input to trigger new GOSSIP

Acceptable approaches: **asyncio** (recommended for Python), threading, or event loop.

---

## 6. Required Log Format

The Phase 3 analysis script will parse these. **Use this exact format:**

```
[CONNECT]       node_id=<id> addr=<ip:port> ts=<ms>
[HELLO_RECV]    from=<addr> node_id=<id> ts=<ms>
[PEER_ADD]      node_id=<id> addr=<addr> ts=<ms>
[PEER_DEL]      node_id=<id> addr=<addr> reason=timeout ts=<ms>
[PING_SENT]     to=<addr> seq=<n> ts=<ms>
[PONG_RECV]     from=<addr> seq=<n> ts=<ms>
[GOSSIP_ORIGIN] msg_id=<id> data=<data> ts=<ms>
[GOSSIP_RECV]   msg_id=<id> from=<addr> ttl=<n> ts=<ms>
[GOSSIP_FWD]    msg_id=<id> to=<addr1,addr2> ttl=<n> ts=<ms>
[GOSSIP_DUP]    msg_id=<id> from=<addr> ts=<ms>
[INVALID_MSG]   from=<addr> reason=<desc> ts=<ms>
```

> `ts` is always Unix epoch in **milliseconds**. This is critical for convergence time analysis.

---

## 7. Correctness Requirements

- Each `msg_id` processed **at most once** (enforced by `seen_set`).
- Invalid / malformed JSON **must not crash** the node — catch and log only.
- TTL **must** prevent infinite propagation — never forward when `ttl <= 0`.
- `peer_list` must never exceed `peer_limit` entries.
- Node must never add itself to `peer_list`.
- `seen_set` and `message_store` are **in-memory only** — not persisted across restarts.

---

## 8. Validation Demo (end of Phase 2)

Run 10 nodes on localhost. Trigger one GOSSIP from node 0. Verify at least 9 nodes log `[GOSSIP_RECV]` for the same `msg_id`.

```bash
# Start seed node (no --bootstrap)
./node --port 9000 --fanout 3 --ttl 8 --peer-limit 20 --ping-interval 2 --peer-timeout 6 --seed 0

# Start 9 more nodes
for i in 1..9:
    ./node --port $((9000+i)) --bootstrap 127.0.0.1:9000 --fanout 3 --ttl 8 \
           --peer-limit 20 --ping-interval 2 --peer-timeout 6 --seed $i
```

---

## 9. What Phase 4 Will Add (design accordingly)

Your Phase 2 code will be extended in Phase 4. Keep these in mind for clean architecture:

- **Hybrid Push-Pull**: New messages `IHAVE` / `IWANT`. Nodes periodically broadcast `msg_id` lists; peers request missing ones. This is why `message_store` is required now.
- **Proof-of-Work on HELLO**: `HELLO` payload will include a `pow` field with a nonce satisfying `SHA256(node_id || nonce)` starting with `k` leading zero bits.

Isolate gossip forwarding logic, peer management, and message dispatch in separate functions/modules to make extension easier.
