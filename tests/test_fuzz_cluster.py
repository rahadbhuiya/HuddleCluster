"""Property and fuzz tests for HuddleCluster gossip datagrams and routing."""

from __future__ import annotations

import json
import os
import random

from huddle_cluster import GossipAgent, create_cluster


def test_fuzz_gossip_agent_ingest():
    agent = GossipAgent(node_id="fuzz-node")
    rng = random.Random(2026)

    # Arbitrary binary / malformed UTF-8 / truncated JSON datagrams
    for _ in range(300):
        length = rng.randint(0, 512)
        payload = bytes(rng.randint(0, 255) for _ in range(length))
        agent._ingest(payload)

    # Structurally plausible but adversarial JSON payloads
    for _ in range(150):
        msg = {
            "node_id": rng.choice(["", "n1", "x" * 300, 123, None]),
            "servers": rng.choice([None, "bad", [{"id": "s1", "load": "NaN"}], list(range(50))]),
        }
        agent._ingest(json.dumps(msg).encode("utf-8"))

    assert len(agent._peer_states) <= GossipAgent.MAX_PEERS


def test_fuzz_cluster_routing_keys():
    cluster = create_cluster([
        ("s1", "127.0.0.1", 8001),
        ("s2", "127.0.0.1", 8002),
        ("s3", "127.0.0.1", 8003),
    ])
    rng = random.Random(42)
    try:
        for _ in range(200):
            key = os.urandom(rng.randint(0, 48)).decode("utf-8", errors="replace")
            srv = cluster.get_server(affinity_key=key)
            assert srv is not None
    finally:
        cluster.stop()
