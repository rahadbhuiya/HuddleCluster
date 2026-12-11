"""Regression tests for Round-3 audit findings."""

import math
import os
import tempfile
import threading
import pytest

from huddle_cluster import HuddleCluster, Server, ServerMetrics
from huddle_cluster_pkg.cluster_autoscaler import ClusterAutoScaler
from huddle_cluster_pkg.cluster_canary_deployment import ClusterCanaryDeployment
from huddle_cluster_pkg.cluster_scheduler import ClusterScheduler, _node_fitness
from huddle_cluster_pkg.cluster_webhooks import WebhookSubscription
from huddle_cluster_pkg.discovery_k8s import K8sDiscovery
from huddle_cluster_pkg.geo_routing import GeoCoordinates, GeoRouter


def test_h1_error_rate_decays_on_success():
    hc = HuddleCluster()
    s = Server("s1", "127.0.0.1", 8001)
    hc.add_server(s)
    for i in range(500):
        if i % 100 == 0:
            try:
                with hc.get_server_context():
                    raise RuntimeError("transient")
            except RuntimeError:
                pass
        else:
            with hc.get_server_context():
                pass
    assert s.metrics.error_rate < 0.1
    assert s.metrics.is_healthy


def test_h1c_load_state_sanitizes_nan_inf():
    hc = HuddleCluster()
    s = Server("s1", "127.0.0.1", 8001)
    hc.add_server(s)
    with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as f:
        f.write(
            '{"servers":{"s1":{"temperature":NaN,"avg_response_ms":Infinity,'
            '"error_rate":"bad","histogram_samples":[10.0,NaN,-5.0]}}}'
        )
        path = f.name
    try:
        restored = hc.load_state(path)
        assert restored == 1
        assert math.isfinite(s.temperature) and s.temperature == 0.0
        assert math.isfinite(s.metrics.avg_response_ms) and s.metrics.avg_response_ms == 0.0
        assert math.isfinite(s.metrics.error_rate) and s.metrics.error_rate == 0.0
        samples = list(s.metrics._histogram_window)
        assert all(math.isfinite(x) and x >= 0.0 for x in samples)
        assert 10.0 in samples
    finally:
        os.unlink(path)


def test_h2_effective_heat_threshold_never_reaches_one():
    s = Server(id="s1", host="127.0.0.1", port=8001, weight=5.0)
    assert s.effective_heat_threshold(0.55) < 1.0


def test_h3_webhook_masks_headers_and_url():
    sub = WebhookSubscription(
        webhook_id="w1",
        url="https://hooks.slack.com/services/T00/B00/SECRET",
        events=["all"],
        secret="s3cr3t",
        headers={"Authorization": "Bearer topsecret"},
    )
    d = sub.to_dict(mask_secret=True)
    assert d["secret"] == "********"
    assert d["headers"]["Authorization"] == "********"
    assert "SECRET" not in d["url"]


def test_h5_h6_scheduler_negative_rps_and_bounded_affinity():
    score = _node_fitness(
        {"status": "alive", "metrics": {"requests_per_sec": -100}},
        now=1.0,
    )
    assert math.isfinite(score) and score > 0.0

    sched = ClusterScheduler(max_affinity_entries=5)
    nodes = [{"node_id": "n1", "status": "alive", "metrics": {}}]
    for i in range(20):
        sched.pick(nodes, affinity_key=f"k{i}")
    assert len(sched._affinity_map) == 5


def test_m1_m2_canary_abort_and_nan():
    c = ClusterCanaryDeployment()
    with pytest.raises(ValueError):
        c.start(weight=float("nan"))
    assert c.start(weight=50.0)
    with pytest.raises(ValueError):
        c.set_weight(float("inf"))
    assert c.abort()
    nodes = [
        {"node_id": "stable-1", "status": "alive", "metadata": {}},
        {"node_id": "canary-1", "status": "alive", "metadata": {"canary": "true"}},
    ]
    picked = c.pick_pool(nodes)
    assert [n["node_id"] for n in picked] == ["stable-1"]


def test_m4_m6_m7_metrics_and_prometheus_escaping():
    m = ServerMetrics()
    m.record_streaming_latency(float("inf"), float("nan"))
    assert m.avg_ttft_ms == 0.0 and m.avg_itl_ms == 0.0

    hc = HuddleCluster()
    hc.add_server(Server("s1", "127.0.0.1", 8001, tags={"k8s.io/name": 'a"b\\c\nd', "server": "override"}))
    prom = hc.prometheus_metrics()
    assert 'k8s_io_name="a\\"b\\\\c\\nd"' in prom


def test_m8_geo_antipodal_and_nan_rtt():
    a = GeoCoordinates(0.0, 0.0)
    b = GeoCoordinates(0.0, 180.0)
    assert math.isfinite(a.distance_to(b))

    gr = GeoRouter()
    gr.register_endpoint("e1", "us-east-1", "127.0.0.1", 8001, initial_rtt_ms=25.0)
    gr.record_rtt("e1", float("nan"))
    assert gr._endpoints["e1"].smoothed_rtt_ms == 25.0


def test_m10_k8s_transient_empty_debounce(monkeypatch):
    import sys
    import types
    monkeypatch.setitem(sys.modules, "kubernetes", types.SimpleNamespace())
    hc = HuddleCluster()
    kd = K8sDiscovery(namespace="default", label_selector="app=web", port=8001)
    kd._cluster = hc
    kd._add_server("10.0.0.1")
    kd._fetch_ready_ips = lambda: []
    kd._sync()
    assert len(hc.all_servers()) == 1
    kd._sync()
    assert len(hc.all_servers()) == 0


def test_m15_m23_validation():
    with pytest.raises(ValueError):
        ClusterAutoScaler(check_interval_sec=0)
    with pytest.raises(ValueError):
        HuddleCluster(cool_threshold=float("nan"))
