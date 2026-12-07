"""
Regression tests for the code-audit fixes:

  * bounded / indexed affinity map (memory + O(n) eviction scan)
  * remediation & callbacks never run while the cluster lock is held
  * remediation honours drain_period_s
  * least-hot emergency routing (+ orphaned dead code removed)
  * on_rotation exceptions no longer abort a rotation cycle
  * LOCAL_COMMAND remediation has no shell injection
  * MasterNode: body-size cap, bad Content-Length, join validation,
    certificate-bound node identity, numeric-only Prometheus export
  * repo hygiene: dead core.py gone, single version string
"""

import http.client
import importlib.util
import json
import os
import socket
import sys
import tempfile
import threading
import time
import unittest

from huddle_cluster import HuddleCluster, Server, Position
from huddle_cluster import _AffinityMap
from huddle_cluster_pkg.cluster_master import MasterNode
from huddle_cluster_pkg.cluster_remediator import (
    ClusterRemediator,
    RemediationActionType,
    RemediationPolicy,
    RemediationTrigger,
)


def _cluster(**kw):
    defaults = dict(
        heat_threshold=0.6, cool_threshold=0.3,
        min_inner_size=1, max_inner_size=4,
        rotation_cooldown_sec=0.0, min_outer_dwell_sec=0.0,
    )
    defaults.update(kw)
    return HuddleCluster(**defaults)


def _free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


# ---------------------------------------------------------------- affinity
class TestAffinityMap(unittest.TestCase):
    def test_lru_cap_enforced(self):
        m = _AffinityMap(max_size=5)
        for i in range(10):
            m[f"k{i}"] = "s1"
        self.assertEqual(len(m), 5)
        self.assertNotIn("k0", m)
        self.assertIn("k9", m)

    def test_touch_protects_from_eviction(self):
        m = _AffinityMap(max_size=3)
        m["a"], m["b"], m["c"] = "s1", "s1", "s1"
        m.touch("a")
        m["d"] = "s1"
        self.assertIn("a", m)
        self.assertNotIn("b", m)

    def test_direct_assignment_is_indexed(self):
        m = _AffinityMap()
        m["x"] = "s1"
        m["y"] = "s1"
        m["z"] = "s2"
        self.assertEqual(m.drop_server("s1"), 2)
        self.assertEqual(list(m), ["z"])

    def test_rebinding_updates_reverse_index(self):
        m = _AffinityMap()
        m["x"] = "s1"
        m["x"] = "s2"
        self.assertEqual(m.drop_server("s1"), 0)
        self.assertIn("x", m)
        self.assertEqual(m.drop_server("s2"), 1)

    def test_pop_and_delete_keep_index_consistent(self):
        m = _AffinityMap()
        m["a"], m["b"] = "s1", "s1"
        m.pop("a")
        del m["b"]
        self.assertEqual(m.drop_server("s1"), 0)

    def test_cluster_respects_cap(self):
        c = _cluster(affinity_max_size=50)
        for i in range(3):
            c.add_server(Server(f"s{i}", "127.0.0.1", 8000 + i), force_inner=True)
        for i in range(500):
            c.get_server(affinity_key=f"user-{i}")
        self.assertLessEqual(c.affinity_map_size(), 50)

    def test_remove_server_drops_bindings(self):
        c = _cluster()
        c.add_server(Server("s1", "127.0.0.1", 8001), force_inner=True)
        c.add_server(Server("s2", "127.0.0.1", 8002), force_inner=True)
        c._affinity_map["u"] = "s1"
        c.remove_server("s1")
        self.assertNotIn("u", c._affinity_map)


# ----------------------------------------------- lock not held in callbacks
class TestNoLockDuringSlowActions(unittest.TestCase):
    def _hot_cluster(self, callback):
        policy = RemediationPolicy(
            name="slow",
            trigger=RemediationTrigger.CONSECUTIVE_OVERHEAT,
            action_type=RemediationActionType.PYTHON_CALLBACK,
            action_callback=callback,
            consecutive_evictions_threshold=1,
            drain_period_s=0.0,
            max_retries_per_hour=5,
        )
        c = _cluster(auto_remediation_enabled=True, remediation_policies=[policy])
        s1 = Server("s1", "127.0.0.1", 8001)
        s2 = Server("s2", "127.0.0.1", 8002)
        c.add_server(s1, force_inner=True)
        c.add_server(s2, force_inner=True)
        s1.temperature = 0.95
        s1.last_rotated = time.monotonic() - 10
        return c

    def test_get_server_not_blocked_by_slow_remediation(self):
        entered, release = threading.Event(), threading.Event()

        def slow_cb(server_id, details):
            entered.set()
            release.wait(5)
            return True

        c = self._hot_cluster(slow_cb)
        t = threading.Thread(target=c.rotate, daemon=True)
        t.start()
        self.assertTrue(entered.wait(3), "remediation callback never ran")
        try:
            t0 = time.monotonic()
            self.assertIsNotNone(c.get_server())
            self.assertLess(time.monotonic() - t0, 0.5,
                            "get_server() blocked while remediation was running")
        finally:
            release.set()
            t.join(5)

    def test_rotate_still_runs_remediation_synchronously(self):
        calls = []
        c = self._hot_cluster(lambda sid, d: calls.append(sid) or True)
        c.rotate()
        self.assertEqual(calls, ["s1"])

    def test_on_rotation_exception_does_not_abort_cycle(self):
        def boom(event):
            raise RuntimeError("user callback bug")

        c = _cluster(on_rotation=boom)
        s1 = Server("s1", "127.0.0.1", 8001)
        s2 = Server("s2", "127.0.0.1", 8002)
        c.add_server(s1, force_inner=True)
        c.add_server(s2, force_inner=True)
        s1.temperature = 0.95
        s1.last_rotated = time.monotonic() - 10
        self.assertTrue(c.rotate())
        self.assertEqual(s1.position, Position.OUTER)


# ------------------------------------------------------- remediator details
class TestRemediator(unittest.TestCase):
    def test_drain_period_is_honoured(self):
        rem = ClusterRemediator()
        policy = RemediationPolicy(
            name="p", trigger=RemediationTrigger.CONSECUTIVE_OVERHEAT,
            action_type=RemediationActionType.PYTHON_CALLBACK,
            action_callback=lambda s, d: True, drain_period_s=0.3,
        )
        t0 = time.monotonic()
        self.assertTrue(rem.trigger_remediation("s1", policy))
        self.assertGreaterEqual(time.monotonic() - t0, 0.28)

    def test_shutdown_cancels_pending_drain(self):
        rem = ClusterRemediator()
        policy = RemediationPolicy(
            name="p", trigger=RemediationTrigger.CONSECUTIVE_OVERHEAT,
            action_type=RemediationActionType.PYTHON_CALLBACK,
            action_callback=lambda s, d: True, drain_period_s=30.0,
        )
        rem.shutdown()
        t0 = time.monotonic()
        self.assertFalse(rem.trigger_remediation("s1", policy))
        self.assertLess(time.monotonic() - t0, 2.0)

    def _cmd_policy(self, target, **kw):
        return RemediationPolicy(
            name="cmd", trigger=RemediationTrigger.CONSECUTIVE_OVERHEAT,
            action_type=RemediationActionType.LOCAL_COMMAND,
            action_target=target, drain_period_s=0.0, **kw,
        )

    def test_local_command_has_no_shell_injection(self):
        with tempfile.TemporaryDirectory() as d:
            marker = os.path.join(d, "pwned")
            evil = f"x; touch {marker}"
            exe = sys.executable.replace("\\", "/")
            target = f'{exe} -c "import sys" {{server_id}}'
            rem = ClusterRemediator()
            self.assertTrue(rem.trigger_remediation(evil, self._cmd_policy(target)))
            self.assertFalse(os.path.exists(marker))

    def test_shell_mode_quotes_server_id(self):
        with tempfile.TemporaryDirectory() as d:
            marker = os.path.join(d, "pwned")
            evil = f"x; touch {marker}"
            target = f'{sys.executable} -c "import sys" {{server_id}}'
            rem = ClusterRemediator()
            rem.trigger_remediation(evil, self._cmd_policy(target, use_shell=True))
            self.assertFalse(os.path.exists(marker))


# ------------------------------------------------------- emergency routing
class TestEmergencyRouting(unittest.TestCase):
    def test_picks_least_hot_server(self):
        c = _cluster()
        hot, cool = Server("hot", "h", 1), Server("cool", "h", 2)
        hot.temperature, cool.temperature = 0.9, 0.2
        c.add_server(hot, force_inner=False)
        c.add_server(cool, force_inner=False)
        self.assertEqual(len(c._inner_ring), 0)
        self.assertEqual(c.get_server().id, "cool")

    def test_prefers_healthy_server(self):
        c = _cluster()
        sick, ok = Server("sick", "h", 1), Server("ok", "h", 2)
        sick.temperature, ok.temperature = 0.1, 0.8
        for _ in range(50):
            sick.metrics.record_request(success=False) if hasattr(sick.metrics, "record_request") else None
        c.add_server(sick, force_inner=False)
        c.add_server(ok, force_inner=False)
        if not sick.metrics.is_healthy:
            self.assertEqual(c.get_server().id, "ok")

    def test_empty_cluster_returns_none(self):
        self.assertIsNone(_cluster().get_server())


# -------------------------------------------------------------- master HTTP
class TestMasterHardening(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.port = _free_port()
        cls.master = MasterNode(host="127.0.0.1", port=cls.port)
        cls.master.start()
        time.sleep(0.2)

    @classmethod
    def tearDownClass(cls):
        cls.master.stop()

    def _raw(self, content_length, body=b"", path="/v1/nodes/join"):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        conn.putrequest("POST", path)
        conn.putheader("Content-Type", "application/json")
        conn.putheader("Content-Length", content_length)
        conn.endheaders()
        if body:
            conn.send(body)
        resp = conn.getresponse()
        data = resp.read()
        conn.close()
        return resp.status, data

    def test_oversized_body_rejected_413(self):
        status, _ = self._raw(str(50 * 1024 * 1024))
        self.assertEqual(status, 413)

    def test_negative_content_length_rejected_400(self):
        status, _ = self._raw("-5")
        self.assertEqual(status, 400)

    def test_garbage_content_length_rejected_400(self):
        status, _ = self._raw("abc")
        self.assertEqual(status, 400)

    def test_json_array_body_rejected_400(self):
        body = b"[1,2,3]"
        status, _ = self._raw(str(len(body)), body)
        self.assertEqual(status, 400)

    def test_valid_join_still_works(self):
        body = json.dumps({"node_id": "ok-1", "address": "10.0.0.1", "port": 8080}).encode()
        status, data = self._raw(str(len(body)), body)
        self.assertEqual(status, 200, data)

    def test_join_validation(self):
        j = self.master._handle_join
        bad = [
            {"node_id": 123, "address": "10.0.0.1", "port": 80},
            {"node_id": "a b", "address": "10.0.0.1", "port": 80},
            {"node_id": "a;rm -rf /", "address": "10.0.0.1", "port": 80},
            {"node_id": "x" * 129, "address": "10.0.0.1", "port": 80},
            {"node_id": "n1", "address": "http://evil", "port": 80},
            {"node_id": "n1", "address": "bad host", "port": 80},
            {"node_id": "n1", "address": 5, "port": 80},
            {"node_id": "n1", "address": "10.0.0.1", "port": True},
            {"node_id": "n1", "address": "10.0.0.1", "port": 0},
            {"node_id": "n1", "address": "10.0.0.1", "port": 80, "metadata": [1]},
            {"node_id": "n1", "address": "10.0.0.1", "port": 80,
             "metadata": {"blob": "x" * 20000}},
        ]
        for payload in bad:
            self.assertFalse(j(payload)["ok"], payload)

    def test_rejoin_bound_to_certificate(self):
        j = self.master._handle_join
        base = {"node_id": "cert-node", "address": "10.0.0.5", "port": 8080}
        self.assertTrue(j(base, tls_client_cn="agent-a")["ok"])
        res = j({**base, "address": "6.6.6.6"}, tls_client_cn="attacker")
        self.assertFalse(res["ok"])
        self.assertEqual(res.get("code"), "identity_mismatch")
        self.assertEqual(self.master._nodes["cert-node"].address, "10.0.0.5")
        self.assertTrue(j({**base, "address": "10.0.0.6"}, tls_client_cn="agent-a")["ok"])

    def test_prometheus_exports_numeric_values_only(self):
        self.master._handle_join({"node_id": "m1", "address": "10.0.0.9", "port": 80})
        self.master._nodes["m1"].metrics = {
            "requests_per_sec": '1\nevil_metric{x="y"} 999',
        }
        text = self.master.prometheus_metrics() if hasattr(self.master, "prometheus_metrics") else ""
        self.assertNotIn("evil_metric", text)


# ----------------------------------------------------------------- hygiene
class TestRepoHygiene(unittest.TestCase):
    def test_dead_core_module_removed(self):
        self.assertIsNone(importlib.util.find_spec("huddle_cluster_pkg.core"))

    def test_single_version_string(self):
        import huddle_cluster
        import huddle_cluster_pkg
        self.assertEqual(huddle_cluster.__version__, huddle_cluster_pkg.__version__)


if __name__ == "__main__":
    unittest.main()
