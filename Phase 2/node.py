"""
Gossip Protocol Node — Phase 2 Implementation
Based on phase1_gossip_design.md specification.

Usage:
    python node.py --port 9000 --fanout 3 --ttl 8 --peer-limit 20 \
                   --ping-interval 2 --peer-timeout 6 --seed 0
    python node.py --port 9001 --bootstrap 127.0.0.1:9000 \
                   --fanout 3 --ttl 8 --peer-limit 20 \
                   --ping-interval 2 --peer-timeout 6 --seed 1
"""

import argparse
import asyncio
import json
import random
import sys
import time
import uuid
from typing import Optional


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def now_ms() -> int:
    """Current Unix epoch time in milliseconds."""
    return int(time.time() * 1000)


def log(tag: str, **fields) -> None:
    """Print a structured log line parseable by the Phase 3 analysis script."""
    parts = " ".join(f"{k}={v}" for k, v in fields.items())
    print(f"[{tag}] {parts}", flush=True)


# ---------------------------------------------------------------------------
# UDP Protocol
# ---------------------------------------------------------------------------

class UDPProtocol(asyncio.DatagramProtocol):
    """asyncio UDP transport glue — hands datagrams to GossipNode."""

    def __init__(self, node: "GossipNode") -> None:
        self.node = node
        self.transport: Optional[asyncio.DatagramTransport] = None

    def connection_made(self, transport: asyncio.DatagramTransport) -> None:  # type: ignore[override]
        self.transport = transport

    def datagram_received(self, data: bytes, addr: tuple) -> None:
        sender_addr = f"{addr[0]}:{addr[1]}"
        asyncio.ensure_future(self.node.handle_datagram(data, sender_addr))

    def error_received(self, exc: Exception) -> None:
        log("INVALID_MSG", from_="unknown", reason=str(exc), ts=now_ms())

    def connection_lost(self, exc: Optional[Exception]) -> None:
        pass


# ---------------------------------------------------------------------------
# GossipNode
# ---------------------------------------------------------------------------

class GossipNode:
    """
    Full Gossip Protocol node.

    State:
        node_id       — UUID4 string, generated once at startup
        self_addr     — "ip:port"
        peer_list     — list of PeerEntry dicts (capped at peer_limit)
        seen_set      — set of msg_id strings
        message_store — msg_id -> full GOSSIP message dict
        config        — argparse namespace with all CLI params
        _rng          — seeded random.Random instance
        _ping_seq     — per-node monotonic PING sequence counter
        _transport    — asyncio UDP transport
    """

    def __init__(self, config: argparse.Namespace) -> None:
        self.config = config
        self.node_id: str = str(uuid.uuid4())
        self.self_addr: str = f"127.0.0.1:{config.port}"
        self.peer_list: list[dict] = []          # list of PeerEntry
        self.seen_set: set[str] = set()
        self.message_store: dict[str, dict] = {}
        self._rng = random.Random(config.seed)
        self._ping_seq: int = 0
        self._transport: Optional[asyncio.DatagramTransport] = None

    # ------------------------------------------------------------------
    # Transport helpers
    # ------------------------------------------------------------------

    def _send(self, msg: dict, addr: str) -> None:
        """Serialize msg to JSON and send to addr (ip:port string)."""
        if self._transport is None:
            return
        try:
            host, port_str = addr.rsplit(":", 1)
            data = json.dumps(msg).encode()
            self._transport.sendto(data, (host, int(port_str)))
        except Exception as exc:
            log("INVALID_MSG", from_=addr, reason=f"send_error:{exc}", ts=now_ms())

    def _build_envelope(self, msg_type: str, payload: dict,
                        msg_id: Optional[str] = None, ttl: int = 0) -> dict:
        return {
            "version":      1,
            "msg_id":       msg_id or str(uuid.uuid4()),
            "msg_type":     msg_type,
            "sender_id":    self.node_id,
            "sender_addr":  self.self_addr,
            "timestamp_ms": now_ms(),
            "ttl":          ttl,
            "payload":      payload,
        }

    # ------------------------------------------------------------------
    # Peer list management
    # ------------------------------------------------------------------

    def _peer_by_addr(self, addr: str) -> Optional[dict]:
        for p in self.peer_list:
            if p["addr"] == addr:
                return p
        return None

    def _peer_by_id(self, node_id: str) -> Optional[dict]:
        for p in self.peer_list:
            if p["node_id"] == node_id:
                return p
        return None

    def _add_peer(self, node_id: str, addr: str) -> bool:
        """
        Add a peer. Returns True if added/already known, False if skipped.
        Evicts Least Recently Active if full (but never evicts recently active peers
        within 2*ping_interval seconds).
        """
        # Never add self
        if addr == self.self_addr or node_id == self.node_id:
            return False

        # Already known — just update node_id if we had a placeholder
        existing = self._peer_by_addr(addr)
        if existing is not None:
            if existing["node_id"] != node_id and node_id:
                existing["node_id"] = node_id
            return True

        entry: dict = {
            "node_id":      node_id,
            "addr":         addr,
            "last_seen_ms": 0,
            "missed_pings": 0,
        }

        if len(self.peer_list) < self.config.peer_limit:
            self.peer_list.append(entry)
            log("PEER_ADD", node_id=node_id, addr=addr, ts=now_ms())
            return True

        # List is full — evict LRA peer (oldest last_seen_ms)
        # But do not evict peers active within 2*ping_interval seconds
        cutoff_ms = now_ms() - int(self.config.ping_interval * 2 * 1000)
        eviction_candidates = [
            p for p in self.peer_list if p["last_seen_ms"] < cutoff_ms
        ]
        if not eviction_candidates:
            # All peers are recently active — no room, skip
            return False

        victim = min(eviction_candidates, key=lambda p: p["last_seen_ms"])
        log("PEER_DEL", node_id=victim["node_id"], addr=victim["addr"],
            reason="lra_eviction", ts=now_ms())
        self.peer_list.remove(victim)
        self.peer_list.append(entry)
        log("PEER_ADD", node_id=node_id, addr=addr, ts=now_ms())
        return True

    def _touch_peer(self, addr: str) -> None:
        """Update last_seen_ms for peer with given addr."""
        peer = self._peer_by_addr(addr)
        if peer is not None:
            peer["last_seen_ms"] = now_ms()

    # ------------------------------------------------------------------
    # Message handlers
    # ------------------------------------------------------------------

    async def handle_datagram(self, data: bytes, sender_addr: str) -> None:
        """Decode and dispatch a raw datagram."""
        try:
            msg = json.loads(data.decode())
        except Exception as exc:
            log("INVALID_MSG", **{"from": sender_addr},
                reason=f"json_decode:{exc}", ts=now_ms())
            return

        if not isinstance(msg, dict) or "msg_type" not in msg:
            log("INVALID_MSG", **{"from": sender_addr},
                reason="missing_msg_type", ts=now_ms())
            return

        # Update liveness for any valid message
        self._touch_peer(sender_addr)

        msg_type = msg.get("msg_type")
        dispatch = {
            "HELLO":      self._handle_hello,
            "GET_PEERS":  self._handle_get_peers,
            "PEERS_LIST": self._handle_peers_list,
            "GOSSIP":     self._handle_gossip,
            "PING":       self._handle_ping,
            "PONG":       self._handle_pong,
        }
        handler = dispatch.get(msg_type)
        if handler is None:
            log("INVALID_MSG", **{"from": sender_addr},
                reason=f"unknown_type:{msg_type}", ts=now_ms())
            return

        try:
            await handler(msg, sender_addr)
        except Exception as exc:
            log("INVALID_MSG", **{"from": sender_addr},
                reason=f"handler_error:{exc}", ts=now_ms())

    async def _handle_hello(self, msg: dict, sender_addr: str) -> None:
        sender_id = msg.get("sender_id", "")
        log("HELLO_RECV", **{"from": sender_addr}, node_id=sender_id, ts=now_ms())
        self._add_peer(sender_id, sender_addr)

    async def _handle_get_peers(self, msg: dict, sender_addr: str) -> None:
        payload = msg.get("payload", {})
        max_peers = int(payload.get("max_peers", self.config.peer_limit))
        # Return live peers excluding the requester
        candidates = [p for p in self.peer_list if p["addr"] != sender_addr]
        selected = candidates[:max_peers]
        peers_payload = {
            "peers": [{"node_id": p["node_id"], "addr": p["addr"]} for p in selected]
        }
        response = self._build_envelope("PEERS_LIST", peers_payload)
        self._send(response, sender_addr)

    async def _handle_peers_list(self, msg: dict, sender_addr: str) -> None:
        # Also treat the sender itself (e.g. the seed) as a peer
        sender_id = msg.get("sender_id", "")
        if sender_addr != self.self_addr:
            added = self._add_peer(sender_id, sender_addr)
            if added and self._peer_by_addr(sender_addr) is not None:
                hello = self._build_envelope("HELLO", {"capabilities": ["udp", "json"]})
                self._send(hello, sender_addr)

        payload = msg.get("payload", {})
        peers = payload.get("peers", [])
        for peer_info in peers:
            nid = peer_info.get("node_id", "")
            addr = peer_info.get("addr", "")
            if addr and addr != self.self_addr:
                added = self._add_peer(nid, addr)
                if added and self._peer_by_addr(addr) is not None:
                    # Send HELLO to newly discovered peer
                    hello = self._build_envelope(
                        "HELLO", {"capabilities": ["udp", "json"]}
                    )
                    self._send(hello, addr)

    async def _handle_gossip(self, msg: dict, sender_addr: str) -> None:
        msg_id = msg.get("msg_id", "")
        if not msg_id:
            log("INVALID_MSG", **{"from": sender_addr},
                reason="missing_msg_id", ts=now_ms())
            return

        if msg_id in self.seen_set:
            log("GOSSIP_DUP", msg_id=msg_id, **{"from": sender_addr}, ts=now_ms())
            return

        self.seen_set.add(msg_id)
        self.message_store[msg_id] = msg
        log("GOSSIP_RECV", msg_id=msg_id, **{"from": sender_addr},
            ttl=msg.get("ttl", 0), ts=now_ms())

        ttl = int(msg.get("ttl", 0)) - 1
        if ttl <= 0:
            return

        await self._forward_gossip(msg, exclude_addr=sender_addr, ttl=ttl)

    async def _handle_ping(self, msg: dict, sender_addr: str) -> None:
        payload = msg.get("payload", {})
        ping_id = payload.get("ping_id", "")
        seq = payload.get("seq", 0)
        pong = self._build_envelope("PONG", {"ping_id": ping_id, "seq": seq})
        self._send(pong, sender_addr)

    async def _handle_pong(self, msg: dict, sender_addr: str) -> None:
        payload = msg.get("payload", {})
        seq = payload.get("seq", 0)
        peer = self._peer_by_addr(sender_addr)
        if peer is not None:
            peer["missed_pings"] = 0
            peer["last_seen_ms"] = now_ms()
        log("PONG_RECV", **{"from": sender_addr}, seq=seq, ts=now_ms())

    # ------------------------------------------------------------------
    # Gossip forwarding
    # ------------------------------------------------------------------

    async def _forward_gossip(self, msg: dict, exclude_addr: str, ttl: int) -> None:
        """Forward a GOSSIP message to up to fanout random peers (excluding sender)."""
        candidates = [p for p in self.peer_list if p["addr"] != exclude_addr]
        if not candidates:
            return

        k = min(self.config.fanout, len(candidates))
        targets = self._rng.sample(candidates, k)

        # Build forwarded message: update sender fields, keep msg_id + payload + origin
        fwd = dict(msg)
        fwd["sender_id"] = self.node_id
        fwd["sender_addr"] = self.self_addr
        fwd["timestamp_ms"] = now_ms()
        fwd["ttl"] = ttl

        target_addrs = []
        for peer in targets:
            self._send(fwd, peer["addr"])
            target_addrs.append(peer["addr"])

        log("GOSSIP_FWD", msg_id=msg["msg_id"],
            **{"to": ",".join(target_addrs)}, ttl=ttl, ts=now_ms())

    # ------------------------------------------------------------------
    # Gossip origination (user input)
    # ------------------------------------------------------------------

    async def originate_gossip(self, data: str) -> None:
        """Create and propagate a brand-new gossip message from user input."""
        msg_id = str(uuid.uuid4())
        self.seen_set.add(msg_id)
        payload = {
            "topic":               "user",
            "data":                data,
            "origin_id":           self.node_id,
            "origin_timestamp_ms": now_ms(),
        }
        msg = self._build_envelope("GOSSIP", payload, msg_id=msg_id, ttl=self.config.ttl)
        self.message_store[msg_id] = msg
        log("GOSSIP_ORIGIN", msg_id=msg_id, data=repr(data), ts=now_ms())

        candidates = list(self.peer_list)
        if not candidates:
            print("[WARN] No peers to send gossip to.", flush=True)
            return

        k = min(self.config.fanout, len(candidates))
        targets = self._rng.sample(candidates, k)
        target_addrs = []
        for peer in targets:
            self._send(msg, peer["addr"])
            target_addrs.append(peer["addr"])

        log("GOSSIP_FWD", msg_id=msg_id,
            **{"to": ",".join(target_addrs)}, ttl=self.config.ttl, ts=now_ms())

    # ------------------------------------------------------------------
    # PING loop
    # ------------------------------------------------------------------

    async def ping_loop(self) -> None:
        """
        Background coroutine: every ping_interval seconds send PINGs to random peers,
        increment missed_pings, and remove peers that have missed >= 3 PINGs.
        """
        while True:
            await asyncio.sleep(self.config.ping_interval)

            # Remove dead peers first
            dead = [p for p in self.peer_list if p["missed_pings"] >= 3]
            for peer in dead:
                self.peer_list.remove(peer)
                log("PEER_DEL", node_id=peer["node_id"], addr=peer["addr"],
                    reason="timeout", ts=now_ms())

            if not self.peer_list:
                continue

            k = min(self.config.fanout, len(self.peer_list))
            targets = self._rng.sample(self.peer_list, k)
            for peer in targets:
                self._ping_seq += 1
                seq = self._ping_seq
                ping_id = str(uuid.uuid4())
                ping = self._build_envelope("PING", {"ping_id": ping_id, "seq": seq})
                self._send(ping, peer["addr"])
                peer["missed_pings"] += 1
                log("PING_SENT", to=peer["addr"], seq=seq, ts=now_ms())

    # ------------------------------------------------------------------
    # Bootstrap
    # ------------------------------------------------------------------

    async def bootstrap(self) -> None:
        """
        Join the network via the seed node.
        Sends HELLO + GET_PEERS, waits for PEERS_LIST (retries up to 3 times),
        sends HELLO to each discovered peer, then starts ping_loop.
        """
        seed_addr = self.config.bootstrap
        hello = self._build_envelope("HELLO", {"capabilities": ["udp", "json"]})
        get_peers = self._build_envelope(
            "GET_PEERS", {"max_peers": self.config.peer_limit}
        )

        max_retries = 3
        for attempt in range(1, max_retries + 1):
            print(
                f"[bootstrap] Attempt {attempt}: contacting seed {seed_addr}",
                flush=True,
            )
            self._send(hello, seed_addr)
            self._send(get_peers, seed_addr)

            # Wait up to peer_timeout for the seed to appear in peer_list
            deadline = asyncio.get_event_loop().time() + self.config.peer_timeout
            while asyncio.get_event_loop().time() < deadline:
                if self.peer_list:
                    break
                await asyncio.sleep(0.2)

            if self.peer_list:
                print(
                    f"[bootstrap] Connected. Peers: {[p['addr'] for p in self.peer_list]}",
                    flush=True,
                )
                return

        print(
            f"[bootstrap] ERROR: Could not reach seed {seed_addr} after {max_retries} attempts.",
            flush=True,
        )
        sys.exit(1)

    # ------------------------------------------------------------------
    # User input loop
    # ------------------------------------------------------------------

    async def input_loop(self) -> None:
        """
        Read lines from stdin asynchronously. Each non-empty line becomes a GOSSIP.
        """
        loop = asyncio.get_event_loop()
        print(
            f"[input] Type a message and press Enter to gossip. (node {self.self_addr})",
            flush=True,
        )
        while True:
            try:
                line = await loop.run_in_executor(None, sys.stdin.readline)
            except EOFError:
                break
            line = line.rstrip("\n").strip()
            if line:
                await self.originate_gossip(line)

    # ------------------------------------------------------------------
    # Entry point
    # ------------------------------------------------------------------

    async def run(self) -> None:
        loop = asyncio.get_event_loop()

        # Bind UDP socket
        transport, _ = await loop.create_datagram_endpoint(
            lambda: UDPProtocol(self),
            local_addr=("0.0.0.0", self.config.port),
        )
        self._transport = transport

        log("CONNECT", node_id=self.node_id, addr=self.self_addr, ts=now_ms())

        if self.config.bootstrap:
            # Bootstrap: join via seed node, then start ping loop
            await self.bootstrap()
            asyncio.ensure_future(self.ping_loop())
        else:
            # This IS the seed node
            print(
                f"[seed] Listening on port {self.config.port} (no bootstrap).",
                flush=True,
            )
            asyncio.ensure_future(self.ping_loop())

        # Always run input loop so user can originate gossip
        await self.input_loop()


# ---------------------------------------------------------------------------
# CLI / main
# ---------------------------------------------------------------------------

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Gossip Protocol Node")
    parser.add_argument("--port",           type=int, required=True,
                        help="UDP port to listen on")
    parser.add_argument("--bootstrap",      type=str, default=None,
                        help="ip:port of seed node (omit if this IS the seed)")
    parser.add_argument("--fanout",         type=int, default=3,
                        help="Peers to forward each GOSSIP to (default: 3)")
    parser.add_argument("--ttl",            type=int, default=8,
                        help="Initial TTL for new GOSSIP messages (default: 8)")
    parser.add_argument("--peer-limit",     type=int, default=20, dest="peer_limit",
                        help="Max entries in peer_list (default: 20)")
    parser.add_argument("--ping-interval",  type=float, default=2.0, dest="ping_interval",
                        help="Seconds between PING cycles (default: 2)")
    parser.add_argument("--peer-timeout",   type=float, default=6.0, dest="peer_timeout",
                        help="Seconds before a peer is considered suspicious (default: 6)")
    parser.add_argument("--seed",           type=int, default=None,
                        help="RNG seed for reproducible peer selection")
    return parser.parse_args()


def main() -> None:
    config = parse_args()
    node = GossipNode(config)
    try:
        asyncio.run(node.run())
    except KeyboardInterrupt:
        print("\n[shutdown] Node stopped.", flush=True)


if __name__ == "__main__":
    main()
