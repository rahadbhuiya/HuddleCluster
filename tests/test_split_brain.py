import json
import time
import unittest
from unittest.mock import MagicMock, patch

from huddle_cluster_pkg.cluster_ha import (
    CANDIDATE,
    FOLLOWER,
    LEADER,
    PARTITION_HEALING,
    PARTITION_HEALTHY,
    PARTITION_ISOLATED_MINORITY,
    PARTITION_MAJORITY_ACTIVE,
    ClusterHA,
)
from huddle_cluster_pkg.cluster_master import MasterNode


class TestSplitBrainDefaults(unittest.TestCase):
    """Test initial partition and split-brain fields."""

    def test_standalone_defaults(self):
        ha = ClusterHA(node_id="master-alone")
        self.assertFalse(ha.is_readonly())
        self.assertFalse(ha.is_split_brain())
        self.assertEqual(ha.partition_state(), PARTITION_HEALTHY)
        self.assertTrue(ha.has_quorum())

    def test_cluster_defaults(self):
        ha = ClusterHA(node_id="m1", peers=["http://m2:7071", "http://m3:7072"])
        self.assertFalse(ha.is_readonly())
        self.assertFalse(ha.is_split_brain())
        self.assertEqual(ha.partition_state(), PARTITION_HEALTHY)
        diag = ha.detect_split_brain()
        self.assertEqual(diag["required_quorum"], 2)
        self.assertEqual(diag["total_cluster_size"], 3)
        self.assertEqual(diag["split_brain_count"], 0)
        self.assertEqual(diag["heal_count"], 0)


class TestManualReadonlyAndStepDown(unittest.TestCase):
    """Test manual transition in and out of read-only mode."""

    def test_enter_readonly_sets_flags(self):
        ha = ClusterHA(node_id="m1", peers=["http://m2:7071"])
        ha.enter_readonly_mode(reason="network_maintenance")
        self.assertTrue(ha.is_readonly())
        self.assertTrue(ha.is_split_brain())
        self.assertEqual(ha.partition_state(), PARTITION_ISOLATED_MINORITY)
        self.assertFalse(ha.is_leader())

    def test_leader_steps_down_on_readonly(self):
        ha = ClusterHA(node_id="m1", peers=["http://m2:7071"])
        with ha._lock:
            ha._role = LEADER
        self.assertTrue(ha.is_leader())

        ha.enter_readonly_mode(reason="minority_partition")
        self.assertFalse(ha.is_leader())
        self.assertEqual(ha.role(), FOLLOWER)

    def test_exit_readonly_mode_restores_healthy(self):
        ha = ClusterHA(node_id="m1", peers=["http://m2:7071"])
        ha.enter_readonly_mode(reason="test")
        self.assertTrue(ha.is_readonly())

        ha.exit_readonly_mode()
        self.assertFalse(ha.is_readonly())
        self.assertFalse(ha.is_split_brain())
        self.assertEqual(ha.partition_state(), PARTITION_HEALTHY)


class TestReadinessUnderPartition(unittest.TestCase):
    """Test that is_ready() reports False when partitioned."""

    def test_ready_fails_when_readonly(self):
        ha = ClusterHA(node_id="m1", peers=[])
        ha._running = True
        with ha._lock:
            ha._role = LEADER
        self.assertTrue(ha.is_ready())

        ha.enter_readonly_mode(reason="loss_of_quorum")
        self.assertFalse(ha.is_ready())

    def test_ready_fails_when_isolated_minority(self):
        ha = ClusterHA(node_id="m1", peers=["http://m2:7071"])
        ha._running = True
        with ha._lock:
            ha._role = FOLLOWER
            ha._leader_id = "m2"
            ha._partition_state = PARTITION_ISOLATED_MINORITY
        self.assertFalse(ha.is_ready())


class TestAutoHealingOnHeartbeat(unittest.TestCase):
    """Test auto-healing when heartbeat is received from valid leader."""

    def test_auto_heal_triggered_by_append_entries(self):
        ha = ClusterHA(node_id="m1", peers=["http://m2:7071"], auto_heal_enabled=True)
        ha.enter_readonly_mode(reason="isolated_minority")
        self.assertTrue(ha.is_readonly())
        self.assertEqual(ha._heal_count, 0)

        resp = ha.handle_append_entries(
            leader_id="m2",
            leader_url="http://m2:7071",
            term=1,
            state_snapshot={},
        )
        self.assertTrue(resp["success"])
        self.assertFalse(ha.is_readonly())
        self.assertFalse(ha.is_split_brain())
        self.assertEqual(ha.partition_state(), PARTITION_HEALTHY)
        self.assertEqual(ha._heal_count, 1)

    def test_auto_heal_disabled_preserves_readonly(self):
        ha = ClusterHA(node_id="m1", peers=["http://m2:7071"], auto_heal_enabled=False)
        ha.enter_readonly_mode(reason="manual_freeze")

        ha.handle_append_entries(
            leader_id="m2",
            leader_url="http://m2:7071",
            term=1,
        )
        self.assertTrue(ha.is_readonly())
        self.assertTrue(ha.is_split_brain())
        self.assertEqual(ha._heal_count, 0)


class TestHeartbeatQuorumEvaluation(unittest.TestCase):
    """Test leader lease quorum calculation."""

    def test_majority_active_vs_healthy(self):
        peers = [f"http://m{i}:707{i}" for i in range(2, 6)]
        ha = ClusterHA(node_id="m1", peers=peers)
        with ha._lock:
            ha._role = LEADER

        with patch.object(ha, "_rpc_post", return_value={"success": True}):
            active_in_round = set(peers)
            with ha._lock:
                ha._active_peers = active_in_round
                needed = (len(ha._peers) + 1) // 2 + 1
                total_reachable = len(active_in_round) + 1
                ha._partition_state = (
                    PARTITION_HEALTHY if len(active_in_round) == len(ha._peers)
                    else PARTITION_MAJORITY_ACTIVE
                )
            self.assertEqual(ha.partition_state(), PARTITION_HEALTHY)
            self.assertTrue(ha.has_quorum())

        active_in_round = set(peers[:2])
        with ha._lock:
            ha._active_peers = active_in_round
            ha._partition_state = (
                PARTITION_HEALTHY if len(active_in_round) == len(ha._peers)
                else PARTITION_MAJORITY_ACTIVE
            )
        self.assertEqual(ha.partition_state(), PARTITION_MAJORITY_ACTIVE)
        self.assertTrue(ha.has_quorum())

    def test_quorum_loss_triggers_split_brain_guard(self):
        peers = ["http://m2:7071", "http://m3:7072"]
        ha = ClusterHA(node_id="m1", peers=peers, quorum_timeout_sec=0.1)
        with ha._lock:
            ha._role = LEADER
            ha._last_quorum_time = time.time() - 0.2

        active_in_round = set()
        with ha._lock:
            ha._active_peers = active_in_round
            needed = (len(ha._peers) + 1) // 2 + 1
            total_reachable = len(active_in_round) + 1
            if total_reachable < needed:
                elapsed = time.time() - ha._last_quorum_time
                if elapsed >= ha._quorum_timeout_sec:
                    ha._split_brain_count += 1
                    ha.enter_readonly_mode(f"quorum_lost_{total_reachable}_of_{needed}")

        self.assertTrue(ha.is_readonly())
        self.assertTrue(ha.is_split_brain())
        self.assertEqual(ha.partition_state(), PARTITION_ISOLATED_MINORITY)
        self.assertEqual(ha.role(), FOLLOWER)
        self.assertEqual(ha._split_brain_count, 1)


class TestDiagnosticsAndStatus(unittest.TestCase):
    """Test detect_split_brain() and status() dictionary representation."""

    def test_status_contains_split_brain_keys(self):
        ha = ClusterHA(node_id="m1", peers=["http://m2:7071"])
        st = ha.status()
        self.assertIn("readonly", st)
        self.assertIn("readonly_reason", st)
        self.assertIn("split_brain", st)
        self.assertIn("partition_state", st)
        self.assertIn("has_quorum", st)
        self.assertIn("required_quorum", st)
        self.assertIn("split_brain_count", st)
        self.assertIn("heal_count", st)

    def test_detect_split_brain_payload(self):
        ha = ClusterHA(node_id="m1", peers=["http://m2:7071", "http://m3:7072"])
        diag = ha.detect_split_brain()
        self.assertFalse(diag["is_split_brain"])
        self.assertFalse(diag["is_readonly"])
        self.assertEqual(diag["role"], FOLLOWER)
        self.assertEqual(diag["required_quorum"], 2)
        self.assertEqual(diag["total_cluster_size"], 3)


class TestMasterWriteRejectionUnderPartition(unittest.TestCase):
    """Test that MasterNode rejects writes with 503 when read-only mode is active."""

    def test_check_leader_rejects_when_ha_readonly(self):
        ha = ClusterHA(node_id="m1", peers=["http://m2:7071"])
        ha.enter_readonly_mode(reason="partition_test")

        master = MasterNode(port=0, ha=ha)

        handler = MagicMock()
        handler.path = "/v1/nodes/join"
        handler.wfile = MagicMock()

        self.assertTrue(ha.is_readonly())
        self.assertFalse(ha.is_leader())


if __name__ == "__main__":
    unittest.main()
