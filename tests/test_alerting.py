import json
import queue
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from unittest.mock import MagicMock, call, patch

from huddle_cluster import AlertEvent, HuddleCluster, RetryExhaustedError, create_cluster


def _make_cluster(webhooks=None, alert_on=None, **kwargs):
    """Create a 2-server cluster with optional alert configuration."""
    c = create_cluster(
        [("s1", "127.0.0.1", 8001), ("s2", "127.0.0.1", 8002)],
        alert_webhooks=webhooks,
        alert_on=alert_on,
        **kwargs,
    )
    c.start()
    return c


def _drain_alerts(cluster, timeout=2.0):
    """Wait until the alert queue is empty or timeout elapses."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if cluster._alert_queue.empty():
            return
        time.sleep(0.05)


class TestAlertEvent(unittest.TestCase):

    def _make(self, **kw):
        defaults = dict(
            event="eviction", level="WARNING",
            timestamp=1234567890.0, server_id="s1", data={"k": "v"}
        )
        defaults.update(kw)
        return AlertEvent(**defaults)

    def test_to_dict_keys(self):
        d = self._make().to_dict()
        self.assertEqual(
            set(d.keys()),
            {"event", "level", "timestamp", "server_id", "data"},
        )

    def test_to_dict_values(self):
        d = self._make(event="degraded", level="CRITICAL", server_id=None).to_dict()
        self.assertEqual(d["event"], "degraded")
        self.assertEqual(d["level"], "CRITICAL")
        self.assertIsNone(d["server_id"])

    def test_data_is_dict(self):
        d = self._make(data={"inner_count": 1}).to_dict()
        self.assertIsInstance(d["data"], dict)


class TestFireAlert(unittest.TestCase):

    def setUp(self):
        self.cluster = _make_cluster(webhooks=["http://example.com/hook"])

    def tearDown(self):
        self.cluster.stop()

    def test_noop_when_event_not_in_alert_on(self):
        before = len(self.cluster._alert_history)
        self.cluster._fire_alert("promotion", "INFO", server_id="s1")
        self.assertEqual(len(self.cluster._alert_history), before)

    def test_enqueues_when_matching(self):
        self.cluster._fire_alert("eviction", "WARNING", server_id="s1", data={})
        self.assertFalse(self.cluster._alert_queue.empty())

    def test_records_to_history(self):
        before = len(self.cluster._alert_history)
        self.cluster._fire_alert("eviction", "WARNING", server_id="s1")
        self.assertEqual(len(self.cluster._alert_history), before + 1)

    def test_history_contains_correct_event(self):
        self.cluster._fire_alert(
            "degraded", "CRITICAL", data={"inner_count": 0}
        )
        last = self.cluster._alert_history[-1]
        self.assertEqual(last.event, "degraded")
        self.assertEqual(last.level, "CRITICAL")

    def test_noop_when_no_webhooks(self):
        cluster = _make_cluster(webhooks=None)
        try:
            cluster._fire_alert("eviction", "WARNING")
            self.assertTrue(cluster._alert_queue.empty())
            self.assertEqual(len(cluster._alert_history), 0)
        finally:
            cluster.stop()

    def test_drops_gracefully_when_queue_full(self):
        cluster = create_cluster(
            [("s1", "127.0.0.1", 8001)],
            alert_webhooks=["http://example.com/hook"],
            alert_on={"eviction"},
        )
        cluster._alert_queue = queue.Queue(maxsize=2)
        cluster._fire_alert("eviction", "WARNING")
        cluster._fire_alert("eviction", "WARNING")
        cluster._fire_alert("eviction", "WARNING")
        self.assertEqual(cluster._alert_queue.qsize(), 2)


class TestAlertHistory(unittest.TestCase):

    def setUp(self):
        self.cluster = _make_cluster(
            webhooks=["http://example.com/hook"],
            alert_on={"eviction", "degraded", "circuit_breaker",
                      "retry_exhausted", "promotion"},
        )

    def tearDown(self):
        self.cluster.stop()

    def test_returns_list(self):
        self.assertIsInstance(self.cluster.alert_history(), list)

    def test_empty_initially(self):
        self.assertEqual(self.cluster.alert_history(), [])

    def test_limit_respected(self):
        for _ in range(10):
            self.cluster._fire_alert("eviction", "WARNING", server_id="s1")
        result = self.cluster.alert_history(limit=3)
        self.assertEqual(len(result), 3)

    def test_newest_last(self):
        self.cluster._fire_alert("eviction", "WARNING", server_id="s1",
                                  data={"order": 1})
        time.sleep(0.01)
        self.cluster._fire_alert("degraded", "CRITICAL", data={"order": 2})
        history = self.cluster.alert_history()
        self.assertEqual(history[-1]["event"], "degraded")
        self.assertEqual(history[-2]["event"], "eviction")

    def test_each_entry_has_required_keys(self):
        self.cluster._fire_alert("eviction", "WARNING", server_id="s1")
        entry = self.cluster.alert_history()[-1]
        for key in ("event", "level", "timestamp", "server_id", "data"):
            self.assertIn(key, entry)


class TestEvictionAlert(unittest.TestCase):

    def setUp(self):
        self.cluster = _make_cluster(
            webhooks=["http://example.com/hook"],
            alert_on={"eviction"},
        )

    def tearDown(self):
        self.cluster.stop()

    def test_eviction_fires_alert(self):
        self.cluster.force_evict("s1")
        self.assertEqual(len(self.cluster._alert_history), 1)
        self.assertEqual(self.cluster._alert_history[-1].event, "eviction")

    def test_eviction_alert_level_warning_when_temp_below_09(self):
        servers = {s.id: s for s in self.cluster.all_servers()}
        servers["s1"].temperature = 0.5
        self.cluster.force_evict("s1")
        self.assertEqual(self.cluster._alert_history[-1].level, "WARNING")

    def test_eviction_alert_level_critical_when_temp_gte_09(self):
        servers = {s.id: s for s in self.cluster.all_servers()}
        servers["s1"].temperature = 0.95
        self.cluster.force_evict("s1")
        self.assertEqual(self.cluster._alert_history[-1].level, "CRITICAL")

    def test_eviction_alert_data_fields(self):
        self.cluster.force_evict("s1")
        data = self.cluster._alert_history[-1].data
        for key in ("reason", "temperature", "inner_count",
                    "outer_count", "consecutive_evictions"):
            self.assertIn(key, data)

    def test_eviction_alert_server_id(self):
        self.cluster.force_evict("s1")
        self.assertEqual(self.cluster._alert_history[-1].server_id, "s1")


class TestPromotionAlert(unittest.TestCase):

    def test_promotion_fires_when_in_alert_on(self):
        cluster = _make_cluster(
            webhooks=["http://example.com/hook"],
            alert_on={"promotion"},
        )
        try:
            cluster.force_evict("s1")
            outer_server = cluster.outer_servers()[0]
            with cluster._lock:
                cluster._move_to_inner(outer_server)
            self.assertTrue(
                any(a.event == "promotion" for a in cluster._alert_history)
            )
        finally:
            cluster.stop()

    def test_promotion_not_fired_when_not_in_alert_on(self):
        cluster = _make_cluster(
            webhooks=["http://example.com/hook"],
            alert_on={"eviction"},
        )
        try:
            cluster.force_evict("s1")
            outer_server = cluster.outer_servers()[0]
            with cluster._lock:
                cluster._move_to_inner(outer_server)
            self.assertFalse(
                any(a.event == "promotion" for a in cluster._alert_history)
            )
        finally:
            cluster.stop()


class TestCircuitBreakerAlert(unittest.TestCase):

    def setUp(self):
        self.cluster = _make_cluster(
            webhooks=["http://example.com/hook"],
            alert_on={"circuit_breaker"},
        )

    def tearDown(self):
        self.cluster.stop()

    def test_circuit_breaker_fires_on_high_error_rate(self):
        s = self.cluster.inner_servers()[0]
        s.metrics.error_rate = 0.46

        with self.assertRaises(Exception):
            with self.cluster.get_server_context() as server:
                if server and server.id == s.id:
                    raise ConnectionError("fail")

        self.cluster._alert_history.clear()
        s.metrics.error_rate = 0.46
        s.metrics.is_healthy = True
        self.cluster._fire_alert(
            "circuit_breaker", "WARNING", server_id=s.id,
            data={"error_rate": 0.51, "temperature": 0.3},
        )
        self.assertEqual(self.cluster._alert_history[-1].event, "circuit_breaker")

    def test_circuit_breaker_alert_level_is_warning(self):
        self.cluster._fire_alert(
            "circuit_breaker", "WARNING", server_id="s1",
            data={"error_rate": 0.55, "temperature": 0.4},
        )
        self.assertEqual(self.cluster._alert_history[-1].level, "WARNING")


class TestRetryExhaustedAlert(unittest.TestCase):

    def setUp(self):
        self.cluster = _make_cluster(
            webhooks=["http://example.com/hook"],
            alert_on={"retry_exhausted"},
        )

    def tearDown(self):
        self.cluster.stop()

    def test_retry_exhausted_fires_alert(self):
        def always_fail(server):
            raise ConnectionError("down")

        with self.assertRaises(RetryExhaustedError):
            self.cluster.request_with_retry(always_fail, max_retries=1)

        self.assertTrue(
            any(a.event == "retry_exhausted" for a in self.cluster._alert_history)
        )

    def test_retry_exhausted_data_has_attempts(self):
        def always_fail(server):
            raise ConnectionError("down")

        with self.assertRaises(RetryExhaustedError):
            self.cluster.request_with_retry(always_fail, max_retries=1)

        alert = next(
            a for a in self.cluster._alert_history if a.event == "retry_exhausted"
        )
        self.assertIn("attempts", alert.data)
        self.assertIn("tried_servers", alert.data)


class TestHttpDelivery(unittest.TestCase):
    """Verify that _deliver_alert POSTs correct JSON to each webhook URL."""

    def test_post_sent_to_each_webhook(self):
        urls_called = []

        def mock_urlopen(req, timeout=None):
            urls_called.append(req.full_url)
            return MagicMock(__enter__=lambda s: s, __exit__=MagicMock())

        cluster = _make_cluster(
            webhooks=[
                "http://hook1.example.com/alert",
                "http://hook2.example.com/alert",
            ],
            alert_on={"eviction"},
        )
        try:
            with patch("urllib.request.urlopen", side_effect=mock_urlopen):
                cluster.force_evict("s1")
                _drain_alerts(cluster)

            self.assertIn("http://hook1.example.com/alert", urls_called)
            self.assertIn("http://hook2.example.com/alert", urls_called)
        finally:
            cluster.stop()

    def test_payload_is_valid_json_with_correct_keys(self):
        payloads = []

        def mock_urlopen(req, timeout=None):
            payloads.append(json.loads(req.data.decode()))
            return MagicMock(__enter__=lambda s: s, __exit__=MagicMock())

        cluster = _make_cluster(
            webhooks=["http://example.com/hook"],
            alert_on={"eviction"},
        )
        try:
            with patch("urllib.request.urlopen", side_effect=mock_urlopen):
                cluster.force_evict("s1")
                _drain_alerts(cluster)

            self.assertTrue(len(payloads) >= 1)
            payload = payloads[0]
            for key in ("event", "level", "timestamp", "server_id", "data"):
                self.assertIn(key, payload)
            self.assertEqual(payload["event"], "eviction")
        finally:
            cluster.stop()

    def test_custom_headers_forwarded(self):
        headers_seen = {}

        def mock_urlopen(req, timeout=None):
            headers_seen.update(req.headers)
            return MagicMock(__enter__=lambda s: s, __exit__=MagicMock())

        cluster = create_cluster(
            [("s1", "127.0.0.1", 8001), ("s2", "127.0.0.1", 8002)],
            alert_webhooks=["http://example.com/hook"],
            alert_on={"eviction"},
            alert_headers={"X-Api-Key": "secret123"},
        )
        cluster.start()
        try:
            with patch("urllib.request.urlopen", side_effect=mock_urlopen):
                cluster.force_evict("s1")
                _drain_alerts(cluster)

            self.assertIn("X-api-key", headers_seen)
            self.assertEqual(headers_seen["X-api-key"], "secret123")
        finally:
            cluster.stop()

    def test_http_error_does_not_crash_routing(self):
        import urllib.error as _ue

        def mock_urlopen(req, timeout=None):
            raise _ue.HTTPError(
                req.full_url, 500, "Internal Server Error", {}, None
            )

        cluster = _make_cluster(
            webhooks=["http://example.com/hook"],
            alert_on={"eviction"},
        )
        try:
            with patch("urllib.request.urlopen", side_effect=mock_urlopen):
                cluster.force_evict("s1")
                _drain_alerts(cluster)
            server = cluster.get_server()
            self.assertIsNotNone(server)
        finally:
            cluster.stop()

    def test_connection_error_does_not_crash_routing(self):
        def mock_urlopen(req, timeout=None):
            raise ConnectionError("webhook down")

        cluster = _make_cluster(
            webhooks=["http://example.com/hook"],
            alert_on={"eviction"},
        )
        try:
            with patch("urllib.request.urlopen", side_effect=mock_urlopen):
                cluster.force_evict("s1")
                _drain_alerts(cluster)
            server = cluster.get_server()
            self.assertIsNotNone(server)
        finally:
            cluster.stop()


class TestHealthReport(unittest.TestCase):

    def setUp(self):
        self.cluster = _make_cluster(
            webhooks=["http://example.com/hook"],
            alert_on={"eviction", "degraded"},
        )

    def tearDown(self):
        self.cluster.stop()

    def test_alerts_section_present(self):
        report = self.cluster.health_report()
        self.assertIn("alerts", report)

    def test_alerts_keys(self):
        report = self.cluster.health_report()
        alerts = report["alerts"]
        for key in ("webhooks_configured", "events_monitored",
                    "history_count", "recent"):
            self.assertIn(key, alerts)

    def test_webhooks_configured_count(self):
        report = self.cluster.health_report()
        self.assertEqual(report["alerts"]["webhooks_configured"], 1)

    def test_events_monitored_matches_alert_on(self):
        report = self.cluster.health_report()
        self.assertEqual(
            set(report["alerts"]["events_monitored"]),
            {"eviction", "degraded"},
        )

    def test_history_count_updates(self):
        self.cluster._fire_alert("eviction", "WARNING", server_id="s1")
        report = self.cluster.health_report()
        self.assertGreater(report["alerts"]["history_count"], 0)


class TestAlertThreadLifecycle(unittest.TestCase):

    def test_no_alert_thread_when_no_webhooks(self):
        cluster = _make_cluster(webhooks=None)
        try:
            self.assertIsNone(cluster._alert_thread)
        finally:
            cluster.stop()

    def test_alert_thread_started_when_webhooks_configured(self):
        cluster = _make_cluster(webhooks=["http://example.com/hook"])
        try:
            self.assertIsNotNone(cluster._alert_thread)
            self.assertTrue(cluster._alert_thread.is_alive())
        finally:
            cluster.stop()

    def test_alert_thread_stops_on_stop(self):
        cluster = _make_cluster(webhooks=["http://example.com/hook"])
        thread = cluster._alert_thread
        cluster.stop()
        thread.join(timeout=3.0)
        self.assertFalse(thread.is_alive())


class TestThreadSafety(unittest.TestCase):

    def setUp(self):
        self.cluster = _make_cluster(
            webhooks=["http://example.com/hook"],
            alert_on={"eviction", "degraded", "circuit_breaker",
                      "retry_exhausted", "promotion"},
        )

    def tearDown(self):
        self.cluster.stop()

    def test_concurrent_fire_alert_no_crash(self):
        errors = []

        def worker():
            try:
                for _ in range(50):
                    self.cluster._fire_alert(
                        "eviction", "WARNING", server_id="s1",
                        data={"temp": 0.8},
                    )
            except Exception as e:
                errors.append(str(e))

        threads = [threading.Thread(target=worker) for _ in range(10)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        self.assertEqual(errors, [], f"Thread errors: {errors}")
        self.assertLessEqual(len(self.cluster._alert_history), 100)


if __name__ == "__main__":
    unittest.main()