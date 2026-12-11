"""
HuddleCluster standalone single-instance load balancer.
"""

from __future__ import annotations

import concurrent.futures
import heapq
import http.server
import hmac
import json
import logging
import math
import os
import queue as _queue
import random
import socket
import statistics
import struct
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import OrderedDict, deque
from contextlib import contextmanager
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Generator, Optional

__version__ = "4.29.0"
__author__ = "Rahad Bhuiya"
__license__ = "AGPL-3.0-or-later"


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] HuddleCluster │ %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("huddle")


class Position(Enum):
    INNER    = "inner"
    OUTER    = "outer"
    DRAINING = "draining"


class EvictionReason(Enum):
    OVERHEATED       = "overheated"
    MANUAL           = "manual"
    HEALTH_FAIL      = "health_fail"
    ABSOLUTE_LATENCY = "absolute_latency"


@dataclass
class ServerMetrics:
    """Live metrics snapshot for a server."""
    cpu_usage:             float = 0.0
    memory_usage:          float = 0.0
    active_connections:    int   = 0
    avg_response_ms:       float = 0.0
    error_rate:            float = 0.0
    is_healthy:            bool  = True
    latency_anomaly_score: float = 0.0

    _latency_window: deque = field(
        default_factory=lambda: deque(maxlen=10), repr=False
    )

    _histogram_window: deque = field(
        default_factory=lambda: deque(maxlen=1000), repr=False
    )

    total_tokens_processed: int   = 0
    prompt_tokens:          int   = 0
    completion_tokens:      int   = 0
    avg_ttft_ms:            float = 0.0
    avg_itl_ms:             float = 0.0
    _ttft_window: deque = field(
        default_factory=lambda: deque(maxlen=100), repr=False
    )
    _itl_window: deque = field(
        default_factory=lambda: deque(maxlen=100), repr=False
    )
    _lock: threading.Lock = field(
        default_factory=threading.Lock, repr=False, compare=False
    )

    def record_success(self) -> None:
        """Decay EMA error_rate on a successful request."""
        with self._lock:
            self.error_rate = max(0.0, self.error_rate * 0.95)

    def record_error(self) -> float:
        """Update EMA error_rate on a failed request and return the new value."""
        with self._lock:
            self.error_rate = min(1.0, self.error_rate * 0.9 + 0.1)
            return self.error_rate

    def record_latency(self, ms: float) -> None:
        """Push one latency sample into both the EMA window and the histogram window."""
        if not isinstance(ms, (int, float)) or isinstance(ms, bool) or not math.isfinite(ms) or ms < 0:
            return   # NaN / inf / negative samples would poison the averages
        with self._lock:
            self._latency_window.append(ms)
            self._histogram_window.append(ms)
            if self._latency_window:
                self.avg_response_ms = statistics.mean(list(self._latency_window))

    def record_tokens(self, prompt_tokens: int, completion_tokens: int = 0) -> None:
        """
        v4.20.0: Track tokens processed by this server node.
        """
        self.prompt_tokens += max(0, prompt_tokens)
        self.completion_tokens += max(0, completion_tokens)
        self.total_tokens_processed += max(0, prompt_tokens + completion_tokens)

    def record_streaming_latency(self, ttft_ms: float, itl_ms: Optional[float] = None) -> None:
        """
        v4.20.0: Track streaming Time-To-First-Token (TTFT) and Inter-Token-Latency (ITL).
        """
        with self._lock:
            if isinstance(ttft_ms, (int, float)) and not isinstance(ttft_ms, bool) and math.isfinite(ttft_ms) and ttft_ms > 0:
                self._ttft_window.append(ttft_ms)
                self.avg_ttft_ms = statistics.mean(list(self._ttft_window))
            if itl_ms is not None and isinstance(itl_ms, (int, float)) and not isinstance(itl_ms, bool) and math.isfinite(itl_ms) and itl_ms > 0:
                self._itl_window.append(itl_ms)
                self.avg_itl_ms = statistics.mean(list(self._itl_window))

    def ttft_p95(self) -> float:
        """95th-percentile TTFT from the recent streaming window."""
        with self._lock:
            if not self._ttft_window:
                return 0.0
            w = sorted(self._ttft_window)
        idx = int(0.95 * (len(w) - 1))
        return w[idx]

    def update_latency_anomaly(self, cluster_avg_ms: float) -> None:
        """v1.2.0 -- Relative latency anomaly score."""
        if cluster_avg_ms <= 0 or self.avg_response_ms <= 0:
            self.latency_anomaly_score = 0.0
            return
        ratio = self.avg_response_ms / cluster_avg_ms
        self.latency_anomaly_score = max(0.0, min(1.0, (ratio - 1.0) / 2.0))

    def _percentile(self, p: float) -> float:
        """Compute the p-th percentile (0-100) using linear interpolation."""
        with self._lock:
            w = sorted(self._histogram_window)
        n = len(w)
        if n == 0:
            return 0.0
        if n == 1:
            return w[0]
        idx = (p / 100.0) * (n - 1)
        lo = int(idx)
        hi = min(lo + 1, n - 1)
        frac = idx - lo
        return w[lo] + frac * (w[hi] - w[lo])

    def p50_latency(self) -> float:
        """Median latency from the 1000-sample histogram window."""
        return self._percentile(50)

    def p75_latency(self) -> float:
        """75th-percentile latency from the 1000-sample histogram window."""
        return self._percentile(75)

    def p90_latency(self) -> float:
        """90th-percentile latency from the 1000-sample histogram window."""
        return self._percentile(90)

    def p95_latency(self) -> float:
        """
        95th-percentile latency.

        Uses the 1000-sample histogram window when samples exist,
        otherwise returns 0.0.
        """
        return self._percentile(95)

    def p99_latency(self) -> float:
        """
        99th-percentile latency from the 1000-sample histogram window.

        Accurate once the server has received at least 100 requests.
        """
        return self._percentile(99)

    def p999_latency(self) -> float:
        """99.9th-percentile latency from the 1000-sample histogram window."""
        return self._percentile(99.9)

    def latency_histogram(self) -> dict:
        """Full latency percentile snapshot as a dict."""
        return {
            "sample_count": len(self._histogram_window),
            "p50_ms":        round(self.p50_latency(),  3),
            "p75_ms":        round(self.p75_latency(),  3),
            "p90_ms":        round(self.p90_latency(),  3),
            "p95_ms":        round(self.p95_latency(),  3),
            "p99_ms":        round(self.p99_latency(),  3),
            "p999_ms":       round(self.p999_latency(), 3),
        }


@dataclass
class RotationEvent:
    timestamp:   float
    server_id:   str
    direction:   str
    reason:      str
    temperature: float


@dataclass
class AlertEvent:
    """A structured alert fired when a notable cluster event occurs."""
    event:     str
    level:     str
    timestamp: float
    server_id: Optional[str]
    data:      dict

    def to_dict(self) -> dict:
        """Serialize to a JSON-safe dict for HTTP delivery."""
        return {
            "event":     self.event,
            "level":     self.level,
            "timestamp": self.timestamp,
            "server_id": self.server_id,
            "data":      self.data,
        }


class RetryExhaustedError(Exception):
    """Raised by request_with_retry() when every attempt fails."""

    def __init__(
        self,
        last_error: Optional[Exception],
        attempts: int,
        tried_server_ids: list,
    ) -> None:
        self.last_error       = last_error
        self.attempts         = attempts
        self.tried_server_ids = tried_server_ids
        super().__init__(
            f"All {attempts} attempt(s) failed. "
            f"Tried servers: {tried_server_ids}. "
            f"Last error: {last_error!r}"
        )


@dataclass
class TrafficRamp:
    """Tracks a gradual traffic-weight transition for one server."""
    server_id:    str
    start_weight: float
    target_weight: float
    ramp_sec:     float
    start_time:   float = field(default_factory=time.monotonic)

    def current_weight(self) -> float:
        """
        Linearly interpolated weight at the current moment.

        Returns start_weight at t=0, target_weight at t=ramp_sec,
        and target_weight for all t > ramp_sec.
        """
        elapsed  = time.monotonic() - self.start_time
        fraction = min(1.0, elapsed / self.ramp_sec) if self.ramp_sec > 0 else 1.0
        return self.start_weight + fraction * (self.target_weight - self.start_weight)

    def progress(self) -> float:
        """Ramp progress as a fraction in [0.0, 1.0]."""
        if self.ramp_sec <= 0:
            return 1.0
        return min(1.0, (time.monotonic() - self.start_time) / self.ramp_sec)

    def is_complete(self) -> bool:
        """True when the ramp has reached target_weight."""
        return self.progress() >= 1.0

    def to_dict(self) -> dict:
        return {
            "server_id":    self.server_id,
            "start_weight": self.start_weight,
            "target_weight": self.target_weight,
            "ramp_sec":     self.ramp_sec,
            "current_weight": round(self.current_weight(), 4),
            "progress_pct": round(self.progress() * 100, 1),
            "complete":     self.is_complete(),
        }


class Server:
    """Represents one server node inside the HuddleCluster."""

    _W_CPU  = 0.10
    _W_MEM  = 0.05
    _W_CONN = 0.10
    _W_RESP = 0.70
    _W_ERR  = 0.05

    _EMA_ALPHA = 0.25

    def __init__(
        self,
        id:     str,
        host:   str,
        port:   int,
        weight: float = 1.0,
        tags:   Optional[dict] = None,
    ):
        """weight: capacity multiplier. A server with weight=2.0 needs to reach 2x the base heat_threshold before eviction. Use for larger instances that can handle proportionally more load."""
        if weight <= 0:
            raise ValueError("weight must be > 0")
        if not math.isfinite(weight):
            raise ValueError("weight must be finite")
        self.id     = id
        self.host   = host
        self.port   = port
        self.weight = weight
        self.tags   = tags or {}

        self.metrics:     ServerMetrics = ServerMetrics()
        self.position:    Position      = Position.OUTER
        self.temperature: float         = 0.0

        self.last_rotated:     float = time.monotonic()
        self.total_inner_time: float = 0.0
        self.total_outer_time: float = 0.0
        self.rotation_count:   int   = 0

        self._consecutive_evictions: int   = 0
        self._cold_until:            float = 0.0
        self._lock = threading.Lock()

    def is_cold_start(self) -> bool:
        """True if the server is still in its cold-start protection period."""
        return time.monotonic() < self._cold_until

    def effective_heat_threshold(self, base_threshold: float) -> float:
        """Compute the eviction threshold adjusted for this server's weight."""
        return min(0.99, base_threshold * self.weight)


    def update_temperature(self) -> float:
        """Recalculate temperature using EMA."""
        m = self.metrics
        latency_score = (
            m.latency_anomaly_score
            if m.latency_anomaly_score > 0
            else min(m.avg_response_ms / 2_000.0, 1.0)
        )
        raw = (
            m.cpu_usage                                * self._W_CPU  +
            m.memory_usage                             * self._W_MEM  +
            min(m.active_connections / 1_000.0, 1.0)  * self._W_CONN +
            latency_score                              * self._W_RESP +
            m.error_rate                               * self._W_ERR
        )
        raw = max(0.0, min(1.0, raw))

        with self._lock:
            self.temperature = (
                self._EMA_ALPHA * raw
                + (1.0 - self._EMA_ALPHA) * self.temperature
            )
        return self.temperature

    def is_overheated(self, threshold: float) -> bool:
        return self.temperature >= self.effective_heat_threshold(threshold)

    def is_cooled(self, cooldown_threshold: float) -> bool:
        return self.temperature <= cooldown_threshold


    def __lt__(self, other: "Server") -> bool:
        return self.temperature < other.temperature

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Server) and self.id == other.id

    def __hash__(self) -> int:
        return hash(self.id)

    def __repr__(self) -> str:
        return (
            f"Server(id={self.id!r}, "
            f"pos={self.position.value}, "
            f"temp={self.temperature:.3f})"
        )


class _AffinityMap(OrderedDict):
    """
    Bounded (LRU) affinity_key -> server_id map with a reverse index.

    Fixes two scalability problems of the previous plain ``dict``:
      * unbounded growth for high-cardinality keys (session / user ids);
      * O(n) scan of the whole map on every eviction.

    It remains a drop-in ``dict`` replacement (direct item assignment keeps
    the reverse index consistent).
    """

    def __init__(self, max_size: int = 100_000) -> None:
        super().__init__()
        self.max_size = max(1, int(max_size))
        self._by_server: dict = {}

    def _unindex(self, key) -> None:
        sid = OrderedDict.get(self, key)
        if sid is not None:
            keys = self._by_server.get(sid)
            if keys is not None:
                keys.discard(key)
                if not keys:
                    del self._by_server[sid]

    def __setitem__(self, key, server_id) -> None:
        if OrderedDict.__contains__(self, key):
            self._unindex(key)
        OrderedDict.__setitem__(self, key, server_id)
        self._by_server.setdefault(server_id, set()).add(key)
        OrderedDict.move_to_end(self, key)
        while len(self) > self.max_size:
            oldest = next(iter(self))
            self._unindex(oldest)
            OrderedDict.__delitem__(self, oldest)

    def __delitem__(self, key) -> None:
        self._unindex(key)
        OrderedDict.__delitem__(self, key)

    def pop(self, key, *default):
        if OrderedDict.__contains__(self, key):
            self._unindex(key)
        return OrderedDict.pop(self, key, *default)

    def popitem(self, last: bool = True):
        key, value = OrderedDict.popitem(self, last=last)
        keys = self._by_server.get(value)
        if keys is not None:
            keys.discard(key)
            if not keys:
                del self._by_server[value]
        return key, value

    def setdefault(self, key, default=None):
        if OrderedDict.__contains__(self, key):
            return OrderedDict.__getitem__(self, key)
        self[key] = default
        return default

    def clear(self) -> None:
        OrderedDict.clear(self)
        self._by_server.clear()

    def touch(self, key) -> None:
        """Mark *key* as recently used (LRU)."""
        if OrderedDict.__contains__(self, key):
            OrderedDict.move_to_end(self, key)

    def drop_server(self, server_id: str) -> int:
        """Remove every binding to *server_id* in O(bindings of that server)."""
        keys = self._by_server.pop(server_id, None)
        if not keys:
            return 0
        for k in keys:
            if OrderedDict.__contains__(self, k):
                OrderedDict.__delitem__(self, k)
        return len(keys)


class HuddleCluster:
    """Penguin-inspired self-organizing server cluster."""

    DEFAULT_HEAT_THRESHOLD    = 0.55
    DEFAULT_COOL_THRESHOLD    = 0.30

    DEFAULT_MIN_INNER         = 2
    DEFAULT_MAX_INNER         = 5
    DEFAULT_ROTATION_COOLDOWN = 5.0
    DEFAULT_MIN_OUTER_DWELL   = 10.0
    DEFAULT_ROTATION_INTERVAL = 1.0
    DEFAULT_EMA_ALPHA         = 0.60
    MAX_ROTATION_LOG          = 1_000

    def __init__(
        self,
        heat_threshold:            float    = DEFAULT_HEAT_THRESHOLD,
        cool_threshold:            float    = DEFAULT_COOL_THRESHOLD,
        min_inner_size:            int      = DEFAULT_MIN_INNER,
        max_inner_size:            int      = DEFAULT_MAX_INNER,
        rotation_cooldown_sec:     float    = DEFAULT_ROTATION_COOLDOWN,
        min_outer_dwell_sec:       float    = DEFAULT_MIN_OUTER_DWELL,
        ema_alpha:                 float    = DEFAULT_EMA_ALPHA,
        absolute_latency_floor_ms: Optional[float] = None,
        cold_start_sec:            float    = 0.0,
        adaptive_thresholds:       bool     = False,
        gossip_agent:              Optional["GossipAgent"] = None,
        request_timeout_ms:        float    = 500.0,
        circuit_breaker_threshold: float    = 0.5,
        metrics_updater:           Optional[Callable[[Server], None]] = None,
        on_rotation:               Optional[Callable[[RotationEvent], None]] = None,
        on_eviction:               Optional[Callable[["Server", "EvictionReason"], None]] = None,
        state_file:                Optional[str]   = None,
        checkpoint_interval_sec:   float           = 0.0,
        alert_webhooks:            Optional[list]  = None,
        alert_on:                  Optional[set]   = None,
        alert_headers:             Optional[dict]  = None,
        alert_timeout_sec:         float           = 5.0,
        ws_drain_timeout_sec:      float           = 0.0,
        health_check_path:         Optional[str]   = None,
        health_check_interval_sec: float           = 10.0,
        health_check_timeout_sec:  float           = 3.0,
        health_check_failures:     int             = 2,
        canary_probe_path:            Optional[str]   = None,
        canary_probe_interval_sec:    float           = 3.0,
        canary_probe_timeout_sec:     float           = 2.0,
        canary_probe_pings_per_cycle: int             = 3,
        hedging_enabled:              bool            = False,
        hedging_delay_percentile:     float           = 95.0,
        hedging_delay_floor_ms:       float           = 25.0,
        hedging_budget_ratio:         float           = 0.05,
        hedging_max_workers:          int             = 16,
        llm_routing_enabled:          bool            = False,
        llm_token_cost_multiplier:    float           = 0.0005,
        llm_ttft_hedging_delay_ms:    Optional[float] = None,
        ebpf_enabled:                 bool            = False,
        ebpf_interface:               str             = "eth0",
        auto_remediation_enabled:     bool            = False,
        remediation_policies:         Optional[list]  = None,
        remediation_max_retries_per_hour: int         = 3,
        remediation_drain_period_s:   float           = 3.0,
        hardware_sensors_enabled:     bool            = False,
        hardware_sensor_weight:       float           = 0.35,
        hardware_cpu_throttle_c:      float           = 85.0,
        hardware_gpu_throttle_c:      float           = 82.0,
        affinity_max_size:            int             = 100_000,
    ):
        if (
            not isinstance(cool_threshold, (int, float))
            or not isinstance(heat_threshold, (int, float))
            or not math.isfinite(cool_threshold)
            or not math.isfinite(heat_threshold)
            or cool_threshold < 0.0
            or heat_threshold > 1.0
            or cool_threshold >= heat_threshold
        ):
            raise ValueError(
                f"cool_threshold ({cool_threshold}) must be finite, >= 0, "
                f"and strictly less than heat_threshold ({heat_threshold}) <= 1."
            )
        if not isinstance(ema_alpha, (int, float)) or not math.isfinite(ema_alpha) or not (0.0 < ema_alpha <= 1.0):
            raise ValueError("ema_alpha must be finite and in (0, 1]")
        if not isinstance(health_check_interval_sec, (int, float)) or not math.isfinite(health_check_interval_sec) or health_check_interval_sec <= 0:
            raise ValueError("health_check_interval_sec must be > 0")
        if min_inner_size < 1:
            raise ValueError("min_inner_size must be >= 1")
        if max_inner_size < min_inner_size:
            raise ValueError("max_inner_size must be >= min_inner_size")
        if not (0.0 < ema_alpha <= 1.0):
            raise ValueError("ema_alpha must be in (0, 1]")

        self.heat_threshold        = heat_threshold
        self.cool_threshold        = cool_threshold
        self.min_inner_size        = min_inner_size
        self.max_inner_size        = max_inner_size
        self.rotation_cooldown_sec = rotation_cooldown_sec
        self.min_outer_dwell_sec   = min_outer_dwell_sec
        self.ema_alpha             = ema_alpha
        self.absolute_latency_floor_ms = absolute_latency_floor_ms
        self.cold_start_sec            = cold_start_sec
        self._gossip_agent             = gossip_agent
        self.request_timeout_ms        = request_timeout_ms
        self.circuit_breaker_threshold = circuit_breaker_threshold
        self._metrics_updater          = metrics_updater
        self._on_rotation              = on_rotation
        self._on_eviction              = on_eviction

        self._adaptive: Optional[AdaptiveThresholdController] = (
            AdaptiveThresholdController(
                base_heat=heat_threshold,
                base_cool=cool_threshold,
            ) if adaptive_thresholds else None
        )

        self._p95_window: deque = deque(maxlen=100)

        self._request_count: int   = 0
        self._window_start:  float = time.monotonic()
        self._rps_window:    deque = deque(maxlen=60)

        self._affinity_map = _AffinityMap(max_size=affinity_max_size)
        self._tls = threading.local()
        self._remediation_executor = None
        self._executor_lock = threading.Lock()
        self._last_emergency_log = 0.0

        self._retry_stats: dict = {
            "total_retries":       0,
            "successful_retries":  0,
            "exhausted_retries":   0,
        }

        self._state_file:           Optional[str]             = state_file
        self._checkpoint_interval:  float                     = checkpoint_interval_sec
        self._checkpoint_thread:    Optional[threading.Thread] = None
        self._state_write_lock: threading.Lock = threading.Lock()

        _default_alert_on = {"eviction", "degraded", "circuit_breaker", "retry_exhausted"}
        self._alert_webhooks: list  = list(alert_webhooks or [])
        self._alert_on:       set   = set(alert_on) if alert_on is not None else _default_alert_on
        self._alert_headers:  dict  = dict(alert_headers or {})
        self._alert_timeout:  float = alert_timeout_sec
        self._alert_queue:    _queue.Queue = _queue.Queue(maxsize=1000)
        self._alert_thread:   Optional[threading.Thread] = None
        self._alert_history:  deque = deque(maxlen=100)

        self._ws_drain_timeout:  float = ws_drain_timeout_sec
        self._draining_servers:  dict  = {}

        self._ramps: dict = {}

        self._health_check_path:     Optional[str]             = health_check_path
        self._health_check_interval: float                     = health_check_interval_sec
        self._health_check_timeout:  float                     = health_check_timeout_sec
        self._health_check_failures: int                       = max(1, health_check_failures)
        self._health_check_thread:   Optional[threading.Thread] = None
        self._health_fail_counts:    dict                      = {}

        self._canary_probe_path:     Optional[str]             = canary_probe_path
        self._canary_probe_interval: float                     = canary_probe_interval_sec
        self._canary_probe_timeout:  float                     = canary_probe_timeout_sec
        self._canary_probe_pings:    int                       = max(1, canary_probe_pings_per_cycle)
        self._canary_probe_thread:   Optional[threading.Thread] = None
        self._canary_probes_total:   int                       = 0
        self._canary_probes_failed:  int                       = 0
        self._canary_last_probe_ms:  float                     = 0.0

        self._hedging_enabled:          bool                                = hedging_enabled
        self._hedging_delay_percentile: float                               = hedging_delay_percentile
        self._hedging_delay_floor_ms:   float                               = max(1.0, hedging_delay_floor_ms)
        self._hedging_budget_ratio:     float                               = max(0.01, min(1.0, hedging_budget_ratio))
        self._hedging_max_workers:      int                                 = max(1, hedging_max_workers)
        self._hedging_executor:         Optional[concurrent.futures.ThreadPoolExecutor] = None
        self._hedging_total_requests:   int                                 = 0
        self._hedging_hedged_requests:  int                                 = 0
        self._hedging_wins:             int                                 = 0
        self._hedging_throttled:        int                                 = 0
        self._hedging_latency_saved_ms: float                               = 0.0

        self._llm_routing_enabled:       bool            = llm_routing_enabled
        self._llm_token_cost_multiplier: float           = max(0.0, llm_token_cost_multiplier)
        self._llm_ttft_hedging_delay_ms: Optional[float] = llm_ttft_hedging_delay_ms
        self._total_tokens_routed:       int             = 0
        self._total_llm_requests:        int             = 0

        self._ebpf_enabled:              bool            = ebpf_enabled
        self._ebpf_interface:            str             = ebpf_interface
        self._ebpf_dataplane:            Optional[Any]   = None
        if ebpf_enabled:
            try:
                from huddle_cluster_pkg.ebpf_controller import EBPFDataPlane
                self._ebpf_dataplane = EBPFDataPlane(interface=ebpf_interface, enabled=True)
            except Exception as _ebpf_exc:
                log.warning(f"Could not initialize eBPF data plane: {_ebpf_exc}")

        self._auto_remediation_enabled: bool = auto_remediation_enabled
        self._remediator: Optional[Any] = None
        if auto_remediation_enabled or remediation_policies:
            try:
                from huddle_cluster_pkg.cluster_remediator import ClusterRemediator
                self._remediator = ClusterRemediator(
                    policies=remediation_policies or [],
                    enabled=auto_remediation_enabled,
                    max_retries_per_hour=remediation_max_retries_per_hour,
                    default_drain_period_s=remediation_drain_period_s,
                )
            except Exception as _rem_exc:
                log.warning(f"Could not initialize ClusterRemediator: {_rem_exc}")

        self._hardware_sensors_enabled: bool = hardware_sensors_enabled
        self._hardware_sensor_weight: float = max(0.0, min(1.0, hardware_sensor_weight))
        self._hardware_manager: Optional[Any] = None
        if hardware_sensors_enabled:
            try:
                from huddle_cluster_pkg.hardware_sensors import HardwareTelemetryManager
                self._hardware_manager = HardwareTelemetryManager(
                    enabled=True,
                    sensor_weight=self._hardware_sensor_weight,
                    cpu_throttle_c=hardware_cpu_throttle_c,
                    gpu_throttle_c=hardware_gpu_throttle_c,
                )
            except Exception as _hw_exc:
                log.warning(f"Could not initialize HardwareTelemetryManager: {_hw_exc}")

        self._admin_port:   Optional[int]                      = None
        self._admin_server: Optional[http.server.HTTPServer]   = None
        self._admin_thread: Optional[threading.Thread]         = None
        self._inner_ring: deque[Server] = deque()
        self._outer_ring: list[Server]  = []

        self._rotation_log: deque[RotationEvent] = deque(
            maxlen=self.MAX_ROTATION_LOG
        )

        self._lock = threading.RLock()

        self._running = False
        self._rotation_thread: Optional[threading.Thread] = None

        log.info(
            "HuddleCluster initialized -- "
            f"heat={heat_threshold}, cool={cool_threshold}, "
            f"inner=[{min_inner_size}..{max_inner_size}], "
            f"ema_alpha={ema_alpha}, "
            f"floor={absolute_latency_floor_ms}ms, "
            f"cold_start={cold_start_sec}s, "
            f"adaptive={adaptive_thresholds}"
        )


    def add_server(self, server: Server, force_inner: bool = False) -> None:
        """Register a server in the cluster."""
        server._EMA_ALPHA = self.ema_alpha
        with self._lock:
            if self.cold_start_sec > 0:
                server._cold_until = time.monotonic() + self.cold_start_sec
                server.position    = Position.OUTER
                heapq.heappush(self._outer_ring, server)
                log.info(
                    f"Added {server.id!r} -> outer ring "
                    f"(cold start, eligible in {self.cold_start_sec:.0f}s)"
                )
                return
            if force_inner and len(self._inner_ring) < self.max_inner_size:
                server.position = Position.INNER
                self._inner_ring.append(server)
                log.info(f"Added {server.id!r} -> inner ring")
            else:
                server.position = Position.OUTER
                heapq.heappush(self._outer_ring, server)
                log.info(f"Added {server.id!r} -> outer ring")

    def remove_server(self, server_id: str) -> bool:
        """Gracefully remove a server from the cluster."""
        return self._with_deferred(lambda: self._remove_server_impl(server_id))

    def _remove_server_impl(self, server_id: str) -> bool:
        with self._lock:
            for s in list(self._inner_ring):
                if s.id == server_id:
                    self._inner_ring.remove(s)
                    self._affinity_map.drop_server(server_id)
                    log.info(f"Removed {server_id!r} from inner ring")
                    self._maybe_pull_from_outer("maintain_min")
                    return True

            for i, s in enumerate(self._outer_ring):
                if s.id == server_id:
                    self._outer_ring.pop(i)
                    heapq.heapify(self._outer_ring)
                    self._affinity_map.drop_server(server_id)
                    log.info(f"Removed {server_id!r} from outer ring")
                    return True

        log.warning(f"remove_server: {server_id!r} not found")
        return False

    def force_evict(self, server_id: str) -> bool:
        """Manually evict a server from the inner ring to the outer ring."""
        return self._with_deferred(lambda: self._force_evict_impl(server_id))

    def _force_evict_impl(self, server_id: str) -> bool:
        with self._lock:
            for s in list(self._inner_ring):
                if s.id == server_id:
                    self._move_to_outer(s, EvictionReason.MANUAL)
                    return True
        return False

    def _emergency_server(self) -> Optional[Server]:
        """
        Thundering-herd fallback: the inner ring is empty, so route to the
        least-hot server from anywhere in the cluster (preferring healthy
        ones) instead of failing the request.
        """
        candidates = (
            list(self._inner_ring)
            + list(self._outer_ring)
            + [srv for srv, _, _ in self._draining_servers.values()]
        )
        if not candidates:
            return None
        pool = [s for s in candidates if s.metrics.is_healthy] or candidates
        best = min(pool, key=lambda s: s.temperature)
        now = time.monotonic()
        if now - self._last_emergency_log >= 1.0:   # don't log once per request
            self._last_emergency_log = now
            log.warning(
                f"  Inner ring empty! Emergency routing to {best.id!r} "
                f"(temp={best.temperature:.3f}). Check your thresholds."
            )
        return best


    def get_server(self, affinity_key: Optional[str] = None) -> Optional[Server]:
        """Get next server from the inner ring."""
        with self._lock:
            if not self._inner_ring:
                return self._emergency_server()

            if affinity_key is None:
                if self._ramps:
                    return self._weighted_select()
                server = self._inner_ring[0]
                self._inner_ring.rotate(-1)
                return server

            inner_ids = {s.id: s for s in self._inner_ring}
            bound_id  = self._affinity_map.get(affinity_key)

            if bound_id is not None:
                bound_server = inner_ids.get(bound_id)
                if bound_server is not None and bound_server.metrics.is_healthy:
                    self._affinity_map.touch(affinity_key)
                    return bound_server

            server = self._inner_ring[0]
            self._inner_ring.rotate(-1)
            self._affinity_map[affinity_key] = server.id
            return server

    def _weighted_select(self) -> Optional[Server]:
        """Weighted random server selection used when traffic ramps are active."""
        servers = list(self._inner_ring)
        if not servers:
            return None

        weights = []
        for s in servers:
            ramp = self._ramps.get(s.id)
            w    = ramp.current_weight() if ramp else s.weight
            weights.append(max(1e-6, w))

        total = sum(weights)
        r     = random.uniform(0.0, total)
        cumulative = 0.0
        for server, weight in zip(servers, weights):
            cumulative += weight
            if r <= cumulative:
                return server
        return servers[-1]

    def record_latency(self, server: Server, latency_ms: float) -> None:
        """v1.1.0 - Latency Feedback Loop. v1.2.0 - Relative anomaly scoring (cluster-aware)."""
        server.metrics.record_latency(latency_ms)

        with self._lock:
            inner = list(self._inner_ring)
        avgs = [s.metrics.avg_response_ms for s in inner if s.metrics.avg_response_ms > 0]
        cluster_baseline = statistics.median(avgs) if avgs else latency_ms

        server.metrics.update_latency_anomaly(cluster_baseline)
        server.update_temperature()

        with self._lock:
            inner_snap = list(self._inner_ring)
        p95_vals = [s.metrics.p95_latency() for s in inner_snap if s.metrics.p95_latency() > 0]
        if p95_vals:
            cluster_p95 = statistics.mean(p95_vals)
            self._p95_window.append(cluster_p95)
            if self._adaptive:
                self._adaptive.record_p95(cluster_p95)

    def batch_record_latency(self, measurements: list) -> None:
        """v1.3.3 -- Feed multiple latency samples in one call."""
        for server, latency_ms in measurements:
            server.metrics.record_latency(latency_ms)

        with self._lock:
            inner = list(self._inner_ring)
        avgs = [s.metrics.avg_response_ms for s in inner if s.metrics.avg_response_ms > 0]
        cluster_baseline = statistics.median(avgs) if avgs else 1.0

        for server, _ in measurements:
            server.metrics.update_latency_anomaly(cluster_baseline)
            server.update_temperature()

        p95_vals = [s.metrics.p95_latency() for s in inner if s.metrics.p95_latency() > 0]
        if p95_vals:
            cluster_p95 = statistics.mean(p95_vals)
            self._p95_window.append(cluster_p95)
            if self._adaptive:
                self._adaptive.record_p95(cluster_p95)

    def record_tokens(
        self,
        server: Server,
        prompt_tokens: int,
        completion_tokens: int = 0,
        apply_thermal_penalty: bool = True,
    ) -> None:
        """v4.20.0 - AI & LLM Token Feedback Loop."""
        server.metrics.record_tokens(prompt_tokens, completion_tokens)
        total_tokens = prompt_tokens + completion_tokens

        with self._lock:
            self._total_tokens_routed += total_tokens
            self._total_llm_requests += 1

        if apply_thermal_penalty and self._llm_routing_enabled:
            token_heat = min(0.5, total_tokens * self._llm_token_cost_multiplier)
            with server._lock:
                server.temperature = min(1.0, server.temperature + token_heat)

    def record_streaming(
        self,
        server: Server,
        ttft_ms: float,
        itl_ms: Optional[float] = None,
        total_latency_ms: Optional[float] = None,
    ) -> None:
        """v4.20.0 - AI & LLM Streaming Telemetry (TTFT & ITL)."""
        server.metrics.record_streaming_latency(ttft_ms, itl_ms)
        effective_latency = total_latency_ms if total_latency_ms is not None else ttft_ms
        self.record_latency(server, effective_latency)

    @contextmanager
    def get_server_context(
        self, affinity_key: Optional[str] = None
    ) -> Generator[Optional[Server], None, None]:
        """Zero-boilerplate request routing with auto latency recording."""
        server = self.get_server(affinity_key=affinity_key)
        t0 = time.perf_counter()
        try:
            yield server
            if server is not None:
                elapsed_ms = (time.perf_counter() - t0) * 1000
                server.metrics.record_success()
                self.record_latency(server, elapsed_ms)
        except Exception:
            if server is not None:
                elapsed_ms = (time.perf_counter() - t0) * 1000
                self.record_latency(server, elapsed_ms)
                err_rate = server.metrics.record_error()
                if err_rate > 0.5:
                    server.metrics.is_healthy = False
                    self._fire_alert(
                        event="circuit_breaker",
                        level="WARNING",
                        server_id=server.id,
                        data={
                            "error_rate":  round(err_rate, 4),
                            "temperature": round(server.temperature, 4),
                        },
                    )
                server.update_temperature()
            raise

    def clear_affinity(self, key: Optional[str] = None) -> int:
        """Remove sticky-session bindings from the affinity map."""
        with self._lock:
            if key is None:
                count = len(self._affinity_map)
                self._affinity_map.clear()
                return count
            if key in self._affinity_map:
                del self._affinity_map[key]
                return 1
            return 0

    def affinity_map_size(self) -> int:
        """Return the number of active sticky-session bindings."""
        with self._lock:
            return len(self._affinity_map)

    
    

    @contextmanager
    def ws_connection(self, server: Server) -> "Generator[Server, None, None]":
        """Context manager for tracking long-lived connections (WebSocket, SSE, HTTP streaming, gRPC, etc.)."""
        server.metrics.active_connections += 1
        try:
            yield server
        finally:
            server.metrics.active_connections = max(
                0, server.metrics.active_connections - 1
            )

    def ws_open(self, server: Server) -> None:
        """Manually register one long-lived connection on server."""
        server.metrics.active_connections += 1

    def ws_close(self, server: Server) -> None:
        """Manually release one long-lived connection on server."""
        server.metrics.active_connections = max(
            0, server.metrics.active_connections - 1
        )

    def draining_servers(self) -> list:
        """Return servers currently in the DRAINING state."""
        with self._lock:
            return [s for s, _, _ in self._draining_servers.values()]

    
    

    def start_traffic_ramp(
        self,
        server_id:     str,
        initial_weight: float = 0.05,
        target_weight:  float = 1.0,
        ramp_sec:       float = 60.0,
    ) -> TrafficRamp:
        """Gradually increase traffic to a server (canary / rolling deploy)."""
        for _name, _val in (("initial_weight", initial_weight),
                            ("target_weight", target_weight),
                            ("ramp_sec", ramp_sec)):
            if not math.isfinite(_val):
                raise ValueError(f"{_name} must be a finite number, got {_val}")
        if initial_weight <= 0:
            raise ValueError(f"initial_weight must be > 0, got {initial_weight}")
        if target_weight <= 0:
            raise ValueError(f"target_weight must be > 0, got {target_weight}")
        if ramp_sec < 0:
            raise ValueError(f"ramp_sec must be >= 0, got {ramp_sec}")

        with self._lock:
            all_ids = {s.id for s in self.all_servers()}
            if server_id not in all_ids:
                raise ValueError(
                    f"Server {server_id!r} not found in cluster. "
                    f"Known servers: {sorted(all_ids)}"
                )
            ramp = TrafficRamp(
                server_id=server_id,
                start_weight=initial_weight,
                target_weight=target_weight,
                ramp_sec=ramp_sec,
            )
            self._ramps[server_id] = ramp
            log.info(
                f"Traffic ramp started for {server_id!r}: "
                f"{initial_weight}->{target_weight} over {ramp_sec}s"
            )
            return ramp

    def stop_traffic_ramp(self, server_id: str) -> bool:
        """Cancel an active traffic ramp and immediately set the server to its target weight."""
        with self._lock:
            ramp = self._ramps.pop(server_id, None)
            if ramp is None:
                return False
            for s in self.all_servers():
                if s.id == server_id:
                    s.weight = ramp.target_weight
                    break
            log.info(
                f"Traffic ramp cancelled for {server_id!r}; "
                f"weight set to {ramp.target_weight}"
            )
            return True

    def canary_status(self) -> list:
        """Return current status of all active traffic ramps."""
        with self._lock:
            return [ramp.to_dict() for ramp in self._ramps.values()]

    def _update_ramps(self) -> None:
        """Called each rotation cycle to clean up completed ramps."""
        if not self._ramps:
            return

        completed = [sid for sid, r in self._ramps.items() if r.is_complete()]
        server_map = {s.id: s for s in self.all_servers()}

        for sid in completed:
            ramp = self._ramps.pop(sid)
            s    = server_map.get(sid)
            if s:
                s.weight = ramp.target_weight
            log.info(
                f"Traffic ramp complete for {sid!r}; "
                f"weight set to {ramp.target_weight}"
            )

    def _get_server_excluding(self, excluded_ids: set) -> Optional[Server]:
        """Pick the next inner-ring server whose ID is not in excluded_ids."""
        with self._lock:
            if not self._inner_ring:
                return self._emergency_server()

            n = len(self._inner_ring)
            for _ in range(n):
                server = self._inner_ring[0]
                self._inner_ring.rotate(-1)
                if server.id not in excluded_ids:
                    return server

            server = self._inner_ring[0]
            self._inner_ring.rotate(-1)
            return server

    def request_with_retry(
        self,
        fn: "Callable[[Server], Any]",
        max_retries: int = 2,
        retry_on: tuple = (Exception,),
        affinity_key: Optional[str] = None,
    ) -> "Any":
        """Execute fn(server) with automatic retry on a different server each time."""
        if not isinstance(retry_on, tuple):
            retry_on = tuple(retry_on)

        tried_ids:  list           = []
        last_exc:   Optional[Exception] = None

        for attempt in range(max_retries + 1):
            if attempt == 0:
                if affinity_key is not None:
                    server = self.get_server(affinity_key=affinity_key)
                else:
                    server = self.get_server()
            else:
                server = self._get_server_excluding(set(tried_ids))

            if server is None:
                break

            tried_ids.append(server.id)
            t0 = time.perf_counter()

            try:
                result   = fn(server)
                elapsed  = (time.perf_counter() - t0) * 1000
                server.metrics.record_success()
                self.record_latency(server, elapsed)

                if attempt > 0:
                    with self._lock:
                        self._retry_stats["successful_retries"] += 1

                return result

            except Exception as exc:
                elapsed = (time.perf_counter() - t0) * 1000
                self.record_latency(server, elapsed)

                if not isinstance(exc, retry_on):
                    raise

                err_rate = server.metrics.record_error()
                if err_rate > 0.5:
                    server.metrics.is_healthy = False
                    self._fire_alert(
                        event="circuit_breaker",
                        level="WARNING",
                        server_id=server.id,
                        data={
                            "error_rate":  round(err_rate, 4),
                            "temperature": round(server.temperature, 4),
                            "context":     "request_with_retry",
                        },
                    )
                server.update_temperature()

                last_exc = exc
                with self._lock:
                    if attempt < max_retries:
                        self._retry_stats["total_retries"] += 1

        with self._lock:
            self._retry_stats["exhausted_retries"] += 1

        self._fire_alert(
            event="retry_exhausted",
            level="WARNING",
            server_id=None,
            data={
                "attempts":      len(tried_ids),
                "tried_servers": tried_ids,
                "last_error":    repr(last_exc),
            },
        )

        raise RetryExhaustedError(
            last_error=last_exc,
            attempts=len(tried_ids),
            tried_server_ids=tried_ids,
        )
    # ------------------------------------------------------------------
    # Deferred actions: user callbacks / remediation must never run while
    # the cluster lock is held, otherwise get_server() stalls for as long
    # as a subprocess / webhook takes.
    # ------------------------------------------------------------------
    def _run_one(self, fn) -> None:
        try:
            fn()
        except Exception as exc:
            log.warning(f"deferred action failed: {exc}")

    def _dispatch(self, fn, slow: bool = False) -> None:
        pending = getattr(self._tls, "pending", None)
        if pending is None:
            self._run_one(fn)
        else:
            pending.append((fn, slow))

    def _with_deferred(self, fn, background_actions: bool = False):
        if getattr(self._tls, "pending", None) is not None:
            return fn()
        self._tls.pending = []
        try:
            return fn()
        finally:
            pending, self._tls.pending = self._tls.pending, None
            for action, slow in pending:
                if slow and background_actions:
                    self._ensure_remediation_executor().submit(self._run_one, action)
                else:
                    self._run_one(action)

    def _ensure_remediation_executor(self) -> concurrent.futures.ThreadPoolExecutor:
        with self._executor_lock:
            if self._remediation_executor is None:
                self._remediation_executor = concurrent.futures.ThreadPoolExecutor(
                    max_workers=2, thread_name_prefix="huddle-remediate"
                )
            return self._remediation_executor

    def _safe_on_rotation(self, event: "RotationEvent") -> None:
        if self._on_rotation:
            try:
                self._on_rotation(event)
            except Exception as exc:
                log.warning(f"on_rotation callback error: {exc}")

    def _safe_on_eviction(self, server: "Server", reason: "EvictionReason") -> None:
        if self._on_eviction:
            try:
                self._on_eviction(server, reason)
            except Exception as exc:
                log.warning(f"on_eviction callback error: {exc}")

    def _begin_and_defer_remediation(self, server_id: str, policy, details: dict) -> None:
        """Mark quarantine now (cheap, under lock); run the slow action later."""
        if self._remediator.begin_remediation(server_id, policy):
            rem = self._remediator
            self._dispatch(
                lambda: rem.execute_remediation(server_id, policy, details),
                slow=True,
            )

    def rotate(self, background_actions: bool = False) -> bool:
        """
        Run one full rotation cycle (the penguin huddle step).

        Callbacks and remediation actions are executed *after* the cluster
        lock is released. With ``background_actions=True`` (used by the
        rotation daemon) slow remediation actions run on a worker pool so
        they cannot delay the next rotation either.
        """
        return self._with_deferred(self._rotate_impl, background_actions)

    def _rotate_impl(self) -> bool:
        if self._adaptive:
            self.heat_threshold, self.cool_threshold = self._adaptive.maybe_adapt()

        with self._lock:
            rotated = False
            now     = time.monotonic()

            if self._hardware_manager and self._hardware_manager.enabled:
                for s in list(self._inner_ring) + list(self._outer_ring):
                    s.temperature = self._hardware_manager.fuse_temperature(s.id, s.temperature)

            candidates = []
            for s in list(self._inner_ring):
                cooldown_ok  = (now - s.last_rotated) >= self.rotation_cooldown_sec
                overheated   = s.is_overheated(self.heat_threshold)
                unhealthy    = not s.metrics.is_healthy

                floor_breach = (
                    self.absolute_latency_floor_ms is not None
                    and s.metrics.avg_response_ms > 0
                    and s.metrics.avg_response_ms > self.absolute_latency_floor_ms
                )

                if floor_breach and (unhealthy or cooldown_ok):
                    candidates.append((s, EvictionReason.ABSOLUTE_LATENCY))
                elif overheated and (unhealthy or cooldown_ok):
                    candidates.append((s, EvictionReason.OVERHEATED))

            max_evict  = max(1, len(self._inner_ring) // 3)
            safe_evict = len(self._inner_ring) - self.min_inner_size
            to_evict   = candidates[: min(max_evict, max(0, safe_evict))]

            for server, reason in to_evict:
                self._move_to_outer(server, reason)
                rotated = True

            while (
                self._outer_ring
                and len(self._inner_ring) < self.max_inner_size
            ):
                coolest    = self._outer_ring[0]
                dwell_time = time.monotonic() - coolest.last_rotated

                if coolest.is_cold_start():
                    break

                if dwell_time < self.min_outer_dwell_sec:
                    break

                if self._remediator and self._remediator.is_quarantined(coolest.id):
                    break

                if coolest.is_cooled(self.cool_threshold):
                    heapq.heappop(self._outer_ring)
                    self._move_to_inner(coolest)
                    rotated = True
                else:
                    break

            for server in list(self._inner_ring):
                if len(self._inner_ring) <= self.min_inner_size:
                    break
                unhealthy    = not server.metrics.is_healthy
                circuit_open = (
                    self.circuit_breaker_threshold < 1.0
                    and server.metrics.error_rate >= self.circuit_breaker_threshold
                )
                if unhealthy or circuit_open:
                    self._move_to_outer(server, EvictionReason.HEALTH_FAIL)
                    rotated = True
                    if self._remediator and circuit_open:
                        try:
                            pol = self._remediator.record_circuit_breaker_open(server.id)
                            if pol:
                                self._begin_and_defer_remediation(
                                    server.id, pol, {"reason": "circuit_breaker_open", "error_rate": server.metrics.error_rate}
                                )
                        except Exception as _cb_exc:
                            log.debug(f"Circuit breaker remediation error: {_cb_exc}")

            if self._remediator:
                try:
                    for s_id, pol in self._remediator.check_stale_cooling_ring():
                        self._begin_and_defer_remediation(
                            s_id, pol, {"reason": "stale_outer_ring", "timestamp": time.time()}
                        )
                except Exception as _stale_exc:
                    log.debug(f"Stale remediation check error: {_stale_exc}")

            if len(self._inner_ring) < self.min_inner_size:
                self._fire_alert(
                    event="degraded",
                    level="CRITICAL",
                    server_id=None,
                    data={
                        "inner_count":    len(self._inner_ring),
                        "min_inner_size": self.min_inner_size,
                        "outer_count":    len(self._outer_ring),
                    },
                )

            if rotated and self._ebpf_dataplane:
                try:
                    self._ebpf_dataplane.sync_inner_ring(list(self._inner_ring))
                except Exception as _sync_exc:
                    log.debug(f"eBPF map sync failed: {_sync_exc}")

            return rotated


    def _move_to_outer(self, server: Server, reason: EvictionReason) -> None:
        now     = time.monotonic()
        elapsed = now - server.last_rotated
        server.total_inner_time       += elapsed
        server.last_rotated            = now
        server.rotation_count         += 1

        self._affinity_map.drop_server(server.id)
        server._consecutive_evictions += 1

        if reason == EvictionReason.ABSOLUTE_LATENCY:
            server.temperature = max(server.temperature, 0.8)

        self._inner_ring.remove(server)

        if (self._ws_drain_timeout > 0
                and server.metrics.active_connections > 0
                and server.id not in self._draining_servers):
            server.position = Position.DRAINING
            self._draining_servers[server.id] = (server, now, reason)
            log.info(
                f" {server.id!r} inner->draining  "
                f"connections={server.metrics.active_connections}  "
                f"timeout={self._ws_drain_timeout}s  "
                f"reason={reason.value}"
            )
            return

        self._complete_eviction(server, reason)

    def _complete_eviction(self, server: Server, reason: EvictionReason) -> None:
        """
        Place server in the outer ring and fire the eviction event.

        Called directly from _move_to_outer() when draining is not needed,
        and from _check_draining_servers() when drain completes.
        """
        server.position = Position.OUTER
        server.last_rotated = time.monotonic()
        heapq.heappush(self._outer_ring, server)

        event = RotationEvent(
            timestamp=time.time(),
            server_id=server.id,
            direction="inner->outer",
            reason=reason.value,
            temperature=server.temperature,
        )
        self._rotation_log.append(event)
        self._dispatch(lambda: self._safe_on_rotation(event))
        self._dispatch(lambda: self._safe_on_eviction(server, reason))

        log.info(
            f" {server.id!r} inner->outer  "
            f"reason={reason.value}  temp={server.temperature:.3f}  "
            f"evictions={server._consecutive_evictions}"
        )

        self._fire_alert(
            event="eviction",
            level="CRITICAL" if server.temperature >= 0.9 else "WARNING",
            server_id=server.id,
            data={
                "reason":                reason.value,
                "temperature":           round(server.temperature, 4),
                "inner_count":           len(self._inner_ring),
                "outer_count":           len(self._outer_ring),
                "consecutive_evictions": server._consecutive_evictions,
            },
        )

        if self._remediator:
            try:
                matched_pol = self._remediator.record_eviction(server.id, server.temperature)
                if matched_pol:
                    self._begin_and_defer_remediation(
                        server.id,
                        matched_pol,
                        {
                            "reason": reason.value,
                            "temperature": server.temperature,
                            "consecutive_evictions": server._consecutive_evictions,
                        },
                    )
            except Exception as _rem_exc:
                log.debug(f"Auto-remediation eviction trigger error: {_rem_exc}")

    def _move_to_inner(self, server: Server) -> None:
        now     = time.monotonic()
        elapsed = now - server.last_rotated
        server.total_outer_time             += elapsed
        server.position                      = Position.INNER
        server.last_rotated                  = now
        server.rotation_count               += 1
        if server.temperature <= self.cool_threshold:
            server._consecutive_evictions = 0
            if self._remediator:
                try:
                    self._remediator.record_recovery(server.id)
                except Exception:
                    pass

        self._inner_ring.append(server)

        event = RotationEvent(
            timestamp=time.time(),
            server_id=server.id,
            direction="outer->inner",
            reason="cooled",
            temperature=server.temperature,
        )
        self._rotation_log.append(event)
        self._dispatch(lambda: self._safe_on_rotation(event))

        log.info(
            f" {server.id!r} outer->inner  "
            f"reason=cooled  temp={server.temperature:.3f}"
        )

        self._fire_alert(
            event="promotion",
            level="INFO",
            server_id=server.id,
            data={
                "temperature": round(server.temperature, 4),
                "inner_count": len(self._inner_ring),
            },
        )

    def _maybe_pull_from_outer(self, reason: str = "") -> None:
        """Pull from outer to maintain min_inner_size."""
        while (
            self._outer_ring
            and len(self._inner_ring) < self.min_inner_size
        ):
            s = heapq.heappop(self._outer_ring)
            self._move_to_inner(s)
            log.info(f"Pulled {s.id!r} to maintain min_inner ({reason})")


    def start(self, rotation_interval_sec: float = DEFAULT_ROTATION_INTERVAL) -> None:
        """Start the background rotation daemon thread."""
        if self._running:
            log.warning("HuddleCluster already running")
            return
        self._running = True

        if self._state_file:
            try:
                self.load_state()
            except Exception as exc:
                log.warning(f"Could not load state from {self._state_file!r}: {exc}")

        self._rotation_thread = threading.Thread(
            target=self._rotation_loop,
            args=(rotation_interval_sec,),
            name="huddle-rotation",
            daemon=True,
        )
        self._rotation_thread.start()

        if self._checkpoint_interval > 0 and self._state_file:
            self._checkpoint_thread = threading.Thread(
                target=self._checkpoint_loop,
                name="huddle-checkpoint",
                daemon=True,
            )
            self._checkpoint_thread.start()

        if self._gossip_agent:
            self._gossip_agent.start(self)

        if self._alert_webhooks:
            self._alert_thread = threading.Thread(
                target=self._alert_delivery_loop,
                name="huddle-alerts",
                daemon=True,
            )
            self._alert_thread.start()

        if self._health_check_path:
            self._health_check_thread = threading.Thread(
                target=self._health_check_loop,
                name="huddle-health",
                daemon=True,
            )
            self._health_check_thread.start()

        if self._canary_probe_path:
            self._canary_probe_thread = threading.Thread(
                target=self._canary_probe_loop,
                name="huddle-canary-prober",
                daemon=True,
            )
            self._canary_probe_thread.start()

        log.info(f"HuddleCluster started (interval={rotation_interval_sec}s)")

    def stop(self, timeout: float = 5.0, drain_timeout_sec: float = 0.0) -> None:
        """Gracefully stop the rotation daemon."""
        if drain_timeout_sec > 0:
            log.info(f"Draining connections (timeout={drain_timeout_sec}s)...")
            deadline = time.monotonic() + drain_timeout_sec
            while time.monotonic() < deadline:
                with self._lock:
                    total_active = sum(
                        s.metrics.active_connections for s in self._inner_ring
                    )
                if total_active == 0:
                    log.info("All connections drained.")
                    break
                time.sleep(0.05)
            else:
                log.warning("Drain timeout elapsed; stopping with active connections.")

        self._running = False

        if self._state_file:
            try:
                self.save_state()
            except Exception as exc:
                log.warning(f"Could not save state to {self._state_file!r}: {exc}")

        if self._rotation_thread and self._rotation_thread.is_alive():
            self._rotation_thread.join(timeout=timeout)
        if self._checkpoint_thread and self._checkpoint_thread.is_alive():
            self._checkpoint_thread.join(timeout=timeout)
        if self._alert_thread and self._alert_thread.is_alive():
            self._alert_queue.put(None)
            self._alert_thread.join(timeout=timeout)
        if self._health_check_thread and self._health_check_thread.is_alive():
            self._health_check_thread.join(timeout=timeout)
        if self._canary_probe_thread and self._canary_probe_thread.is_alive():
            self._canary_probe_thread.join(timeout=timeout)
        if self._hedging_executor:
            self._hedging_executor.shutdown(wait=False, cancel_futures=True)
            self._hedging_executor = None
        if self._remediator and hasattr(self._remediator, "shutdown"):
            self._remediator.shutdown()
        with self._executor_lock:
            if self._remediation_executor:
                self._remediation_executor.shutdown(wait=False, cancel_futures=True)
                self._remediation_executor = None
        if self._gossip_agent:
            self._gossip_agent.stop()
        log.info("HuddleCluster stopped")

    def _rotation_loop(self, interval: float) -> None:
        while self._running:
            try:
                if self._metrics_updater:
                    for s in self.all_servers():
                        self._metrics_updater(s)
                        s.update_temperature()
                else:
                    for s in self.all_servers():
                        s.update_temperature()

                self._check_draining_servers(background_actions=True)
                self._update_ramps()
                self.rotate(background_actions=True)

            except Exception as exc:
                log.exception(f"Rotation loop error: {exc}")

            time.sleep(interval)

    def _check_draining_servers(self, background_actions: bool = False) -> None:
        """Complete eviction for servers whose drain period has finished."""
        if not self._draining_servers:
            return

        def _locked() -> None:
            with self._lock:      # previously mutated rings without the lock
                self._check_draining_impl()

        self._with_deferred(_locked, background_actions)

    def _check_draining_impl(self) -> None:
        if not self._draining_servers:
            return

        now       = time.monotonic()
        completed = []

        for sid, (server, drain_start, reason) in list(self._draining_servers.items()):
            connections = server.metrics.active_connections
            elapsed     = now - drain_start

            if connections <= 0:
                completed.append((sid, server, reason, elapsed, connections, "drained"))
            elif elapsed >= self._ws_drain_timeout:
                completed.append((sid, server, reason, elapsed, connections, "timeout"))

        for sid, server, reason, elapsed, conns, why in completed:
            del self._draining_servers[sid]

            if why == "timeout":
                log.warning(
                    f" {server.id!r} drain->outer (timeout after {elapsed:.1f}s, "
                    f"connections={conns} still open)"
                )
            else:
                log.info(
                    f" {server.id!r} drain->outer (all connections closed, "
                    f"elapsed={elapsed:.1f}s)"
                )

            self._complete_eviction(server, reason)

    def _checkpoint_loop(self) -> None:
        """
        Background thread: save state to disk every checkpoint_interval_sec.
        Exits cleanly when _running becomes False.
        """
        while self._running:
            time.sleep(self._checkpoint_interval)
            if not self._running:
                break
            try:
                self.save_state()
            except Exception as exc:
                log.warning(f"Auto-checkpoint failed: {exc}")

    
    

    def _health_check_loop(self) -> None:
        """Background thread: ping each server's health endpoint periodically."""
        while self._running:
            deadline = time.monotonic() + self._health_check_interval
            while self._running and time.monotonic() < deadline:
                time.sleep(0.25)
            if not self._running:
                break
            try:
                self._run_health_checks()
            except Exception as exc:
                log.warning(f"Health check loop error: {exc}")

    def _run_health_checks(self) -> None:
        """Ping the health endpoint on every registered server once."""
        path = self._health_check_path
        if not path:
            return

        servers = self.all_servers()
        for server in servers:
            host_fmt = f"[{server.host}]" if ":" in server.host and not server.host.startswith("[") else server.host
            url = f"http://{host_fmt}:{server.port}{path}"
            healthy = False
            try:
                req = urllib.request.Request(url, method="GET")
                with urllib.request.urlopen(req, timeout=self._health_check_timeout) as resp:
                    healthy = 200 <= resp.status < 300
            except Exception:
                healthy = False

            with self._lock:
                sid = server.id
                if healthy:
                    if not server.metrics.is_healthy:
                        server.metrics.is_healthy = True
                        server.metrics.error_rate = 0.0
                        self._health_fail_counts[sid] = 0
                        log.info(f"Health check: {sid!r} recovered ({url})")
                        self._fire_alert(
                            "health_recovered", "INFO",
                            server_id=sid,
                            data={"url": url},
                        )
                    else:
                        self._health_fail_counts[sid] = 0
                else:
                    count = self._health_fail_counts.get(sid, 0) + 1
                    self._health_fail_counts[sid] = count
                    log.warning(
                        f"Health check: {sid!r} failed ({url}) "
                        f"[{count}/{self._health_check_failures}]"
                    )
                    if count >= self._health_check_failures:
                        if server.metrics.is_healthy:
                            server.metrics.is_healthy = False
                            log.warning(
                                f"Health check: {sid!r} marked unhealthy "
                                f"after {count} consecutive failures"
                            )
                            self._fire_alert(
                                "circuit_breaker", "WARNING",
                                server_id=sid,
                                data={
                                    "reason":          "health_check_failed",
                                    "consecutive_failures": count,
                                    "url":             url,
                                },
                            )

    def health_check_status(self) -> list:
        """Return the current health-check state for every registered server."""
        if not self._health_check_path:
            return []
        result = []
        for server in self.all_servers():
            result.append({
                "server_id":           server.id,
                "is_healthy":          server.metrics.is_healthy,
                "consecutive_failures": self._health_fail_counts.get(server.id, 0),
                "health_check_url":    (
                    f"http://{server.host}:{server.port}{self._health_check_path}"
                ),
            })
        return result


    def _canary_probe_loop(self) -> None:
        """
        Background daemon thread: proactively probe resting servers in outer ring.

        Sleeps first for canary_probe_interval_sec so startup is clean and non-racy.
        """
        while self._running:
            deadline = time.monotonic() + self._canary_probe_interval
            while self._running and time.monotonic() < deadline:
                time.sleep(0.25)
            if not self._running:
                break
            try:
                self._run_canary_probes()
            except Exception as exc:
                log.warning(f"Canary probe loop error: {exc}")

    def _run_canary_probes(self) -> None:
        """Probe all resting servers in the outer ring once."""
        path = self._canary_probe_path
        if not path:
            return

        with self._lock:
            outer_servers = list(self._outer_ring)
        if not outer_servers:
            return

        for server in outer_servers:
            host_fmt = f"[{server.host}]" if ":" in server.host and not server.host.startswith("[") else server.host
            url = f"http://{host_fmt}:{server.port}{path}"
            for _ in range(self._canary_probe_pings):
                if not self._running:
                    break
                t0 = time.perf_counter()
                success = False
                try:
                    req = urllib.request.Request(url, method="GET")
                    with urllib.request.urlopen(req, timeout=self._canary_probe_timeout) as resp:
                        success = 200 <= resp.status < 300
                    elapsed_ms = (time.perf_counter() - t0) * 1000.0
                except Exception:
                    elapsed_ms = self.request_timeout_ms
                    success = False

                with self._lock:
                    self._canary_probes_total += 1
                    self._canary_last_probe_ms = elapsed_ms
                    if not success:
                        self._canary_probes_failed += 1
                        server.metrics.record_error()
                    else:
                        server.metrics.record_success()

                self.record_latency(server, elapsed_ms)

    def canary_probe_now(self) -> dict:
        """
        Manually run one synchronous canary probe cycle across all outer-ring servers.

        Returns a dictionary with probe results and updated temperatures.
        """
        path = self._canary_probe_path
        if not path:
            return {"enabled": False, "probed": 0, "results": []}

        with self._lock:
            outer_servers = list(self._outer_ring)

        results = []
        for server in outer_servers:
            host_fmt = f"[{server.host}]" if ":" in server.host and not server.host.startswith("[") else server.host
            url = f"http://{host_fmt}:{server.port}{path}"
            last_ms = 0.0
            last_success = False
            for _ in range(self._canary_probe_pings):
                t0 = time.perf_counter()
                success = False
                try:
                    req = urllib.request.Request(url, method="GET")
                    with urllib.request.urlopen(req, timeout=self._canary_probe_timeout) as resp:
                        success = 200 <= resp.status < 300
                    elapsed_ms = (time.perf_counter() - t0) * 1000.0
                except Exception:
                    elapsed_ms = self.request_timeout_ms
                    success = False

                with self._lock:
                    self._canary_probes_total += 1
                    self._canary_last_probe_ms = elapsed_ms
                    if not success:
                        self._canary_probes_failed += 1
                        server.metrics.record_error()
                    else:
                        server.metrics.record_success()

                self.record_latency(server, elapsed_ms)
                last_ms = elapsed_ms
                last_success = success

            results.append({
                "server_id": server.id,
                "success": last_success,
                "latency_ms": round(last_ms, 2),
                "temperature": round(server.temperature, 4),
                "cooled": server.is_cooled(self.cool_threshold),
            })

        return {
            "enabled": True,
            "probed": len(outer_servers),
            "results": results,
            "total_probes": self._canary_probes_total,
        }

    def canary_probe_status(self) -> dict:
        """Return diagnostic metrics for the canary prober."""
        return {
            "enabled": bool(self._canary_probe_path),
            "path": self._canary_probe_path,
            "interval_sec": self._canary_probe_interval,
            "timeout_sec": self._canary_probe_timeout,
            "pings_per_cycle": self._canary_probe_pings,
            "probes_total": self._canary_probes_total,
            "probes_failed": self._canary_probes_failed,
            "last_probe_ms": round(self._canary_last_probe_ms, 2),
            "outer_servers_monitored": len(self._outer_ring),
        }

    def _ensure_hedging_executor(self) -> concurrent.futures.ThreadPoolExecutor:
        """Ensure the thread pool executor for hedging exists and is active."""
        with self._lock:
            if self._hedging_executor is None:
                self._hedging_executor = concurrent.futures.ThreadPoolExecutor(
                    max_workers=self._hedging_max_workers,
                    thread_name_prefix="HuddleHedge",
                )
            return self._hedging_executor

    def hedged_request(
        self,
        fn: Callable[[Server], Any],
        timeout_ms: Optional[float] = None,
        hedging_delay_ms: Optional[float] = None,
        allow_hedging: bool = True,
        affinity_key: Optional[str] = None,
    ) -> Any:
        """Execute request with Adaptive Request Hedging & Speculative Execution."""
        with self._lock:
            self._hedging_total_requests += 1

        primary = self.get_server(affinity_key=affinity_key)
        if primary is None:
            raise RuntimeError("No available server in cluster to execute request")

        can_hedge = allow_hedging and (self._hedging_enabled or hedging_delay_ms is not None)

        if not can_hedge:
            t0 = time.perf_counter()
            try:
                result = fn(primary)
                elapsed = (time.perf_counter() - t0) * 1000.0
                primary.metrics.record_success()
                self.record_latency(primary, elapsed)
                return result
            except Exception:
                elapsed = (time.perf_counter() - t0) * 1000.0
                self.record_latency(primary, elapsed)
                primary.metrics.record_error()
                raise

        if hedging_delay_ms is not None:
            delay_sec = max(0.001, hedging_delay_ms / 1000.0)
        else:
            with self._lock:
                inner_snap = list(self._inner_ring)
            p95_candidates = [s.metrics.p95_latency() for s in inner_snap if s.metrics.p95_latency() > 0]
            if p95_candidates:
                cluster_p95 = statistics.mean(p95_candidates)
            elif self._p95_window:
                cluster_p95 = statistics.median(self._p95_window)
            else:
                cluster_p95 = self._hedging_delay_floor_ms
            effective_delay = max(self._hedging_delay_floor_ms, cluster_p95)
            delay_sec = effective_delay / 1000.0

        with self._lock:
            ratio = self._hedging_hedged_requests / max(1, self._hedging_total_requests)
            budget_ok = (self._hedging_total_requests < 10) or (ratio < self._hedging_budget_ratio)
            if not budget_ok:
                self._hedging_throttled += 1

        executor = self._ensure_hedging_executor()

        def _execute(server: Server) -> tuple[Any, float, Server]:
            t0 = time.perf_counter()
            try:
                res = fn(server)
                elapsed = (time.perf_counter() - t0) * 1000.0
                server.metrics.record_success()
                self.record_latency(server, elapsed)
                return res, elapsed, server
            except Exception as exc:
                elapsed = (time.perf_counter() - t0) * 1000.0
                self.record_latency(server, elapsed)
                server.metrics.record_error()
                raise exc

        f1 = executor.submit(_execute, primary)

        try:
            res, elapsed, _ = f1.result(timeout=delay_sec)
            return res
        except concurrent.futures.TimeoutError:
            pass
        except Exception:
            if not budget_ok:
                raise

        secondary = None
        with self._lock:
            candidates = [s for s in self._inner_ring if s.id != primary.id]
            if not candidates:
                candidates = [s for s in self._outer_ring if s.id != primary.id]
            if candidates:
                secondary = min(candidates, key=lambda s: s.temperature)

        if secondary is None or not budget_ok:
            remain = (timeout_ms / 1000.0 - delay_sec) if timeout_ms else None
            try:
                res, _, _ = f1.result(timeout=max(0.001, remain) if remain else None)
                return res
            except Exception:
                raise

        with self._lock:
            self._hedging_hedged_requests += 1

        f2 = executor.submit(_execute, secondary)

        done, not_done = concurrent.futures.wait(
            [f1, f2],
            timeout=(timeout_ms / 1000.0 - delay_sec) if timeout_ms else None,
            return_when=concurrent.futures.FIRST_COMPLETED,
        )

        if not done:
            raise TimeoutError(f"Hedged request timed out across primary {primary.id} and backup {secondary.id}")

        first_fut = next(iter(done))
        try:
            res, elapsed, server = first_fut.result()
            if server.id == secondary.id:
                with self._lock:
                    self._hedging_wins += 1
            return res
        except Exception:
            other_futs = list(not_done)
            if other_futs:
                try:
                    res, elapsed, server = other_futs[0].result(
                        timeout=(timeout_ms / 1000.0) if timeout_ms else None
                    )
                    if server.id == secondary.id:
                        with self._lock:
                            self._hedging_wins += 1
                    return res
                except Exception:
                    raise
            raise

    def hedging_status(self) -> dict:
        """Return diagnostic metrics for Adaptive Request Hedging."""
        with self._lock:
            total = self._hedging_total_requests
            hedged = self._hedging_hedged_requests
            ratio = round(hedged / max(1, total), 4)
            return {
                "enabled": self._hedging_enabled,
                "delay_percentile": self._hedging_delay_percentile,
                "delay_floor_ms": self._hedging_delay_floor_ms,
                "budget_ratio": self._hedging_budget_ratio,
                "total_requests": total,
                "hedged_requests": hedged,
                "hedged_wins": self._hedging_wins,
                "hedged_throttled": self._hedging_throttled,
                "effective_hedging_ratio": ratio,
            }

    def hedged_llm_request(
        self,
        fn: Callable[[Server], Any],
        prompt_tokens: int = 0,
        estimated_completion_tokens: int = 0,
        timeout_ms: Optional[float] = None,
        ttft_hedging_delay_ms: Optional[float] = None,
        affinity_key: Optional[str] = None,
    ) -> Any:
        """v4.20.0 - AI/LLM Token-Aware & TTFT Speculative Execution Gateway."""
        effective_delay = (
            ttft_hedging_delay_ms
            if ttft_hedging_delay_ms is not None
            else self._llm_ttft_hedging_delay_ms
        )

        def _wrapped_llm_call(srv: Server) -> Any:
            res = fn(srv)
            self.record_tokens(
                srv,
                prompt_tokens=prompt_tokens,
                completion_tokens=estimated_completion_tokens,
                apply_thermal_penalty=True,
            )
            return res

        return self.hedged_request(
            fn=_wrapped_llm_call,
            timeout_ms=timeout_ms,
            hedging_delay_ms=effective_delay,
            allow_hedging=True,
            affinity_key=affinity_key,
        )

    def llm_status(self) -> dict:
        """Return diagnostic metrics for LLM token routing and streaming."""
        with self._lock:
            all_s = self.all_servers()
            ttft_vals = [s.metrics.avg_ttft_ms for s in all_s if s.metrics.avg_ttft_ms > 0]
            itl_vals = [s.metrics.avg_itl_ms for s in all_s if s.metrics.avg_itl_ms > 0]
            return {
                "enabled": self._llm_routing_enabled,
                "token_cost_multiplier": self._llm_token_cost_multiplier,
                "total_tokens_routed": self._total_tokens_routed,
                "total_llm_requests": self._total_llm_requests,
                "avg_cluster_ttft_ms": round(statistics.mean(ttft_vals), 2) if ttft_vals else 0.0,
                "avg_cluster_itl_ms": round(statistics.mean(itl_vals), 2) if itl_vals else 0.0,
                "server_token_stats": {
                    s.id: {
                        "total_tokens": s.metrics.total_tokens_processed,
                        "prompt_tokens": s.metrics.prompt_tokens,
                        "completion_tokens": s.metrics.completion_tokens,
                        "avg_ttft_ms": round(s.metrics.avg_ttft_ms, 2),
                        "ttft_p95_ms": round(s.metrics.ttft_p95(), 2),
                        "avg_itl_ms": round(s.metrics.avg_itl_ms, 2),
                    }
                    for s in all_s
                },
            }

    def sync_ebpf(self) -> int:
        """Manually trigger synchronization of active inner servers to Linux eBPF data plane."""
        if self._ebpf_dataplane:
            with self._lock:
                return self._ebpf_dataplane.sync_inner_ring(list(self._inner_ring))
        return 0

    def ebpf_status(self) -> dict:
        """Return diagnostic metrics for Linux eBPF/XDP zero-copy data plane."""
        if self._ebpf_dataplane:
            return self._ebpf_dataplane.telemetry_status()
        return {
            "ebpf_kernel_mode": False,
            "supported_os": False,
            "interface": self._ebpf_interface,
            "active_server_count": 0,
            "total_packets_forwarded": 0,
            "active_table": [],
        }

    def remediation_status(self) -> dict:
        """Return diagnostic metrics for autonomous auto-remediation and self-healing."""
        if self._remediator:
            return self._remediator.telemetry_status()
        return {
            "enabled": False,
            "active_policies": 0,
            "total_actions": 0,
            "successful_actions": 0,
            "failed_actions": 0,
            "throttled_actions": 0,
            "quarantined_count": 0,
            "quarantined_servers": [],
            "server_states": {},
            "recent_history": [],
        }

    def trigger_manual_remediation(self, server_id: str, reason: str = "manual") -> bool:
        """Manually trigger self-healing workflow on a designated server."""
        if not self._remediator:
            return False
        from huddle_cluster_pkg.cluster_remediator import RemediationActionType, RemediationPolicy, RemediationTrigger
        with self._lock:
            pol = None
            for p in self._remediator.policies:
                if p.enabled:
                    pol = p
                    break
            if not pol:
                pol = RemediationPolicy(
                    name="default_manual_policy",
                    trigger=RemediationTrigger.MANUAL,
                    action_type=RemediationActionType.PYTHON_CALLBACK,
                    action_callback=lambda s, d: True,
                )
        return self._remediator.trigger_remediation(server_id, pol, {"reason": reason, "manual": True})

    def clear_remediation_quarantine(self, server_id: str) -> bool:
        """Clear quarantine on a server and restore it to HEALTHY."""
        if self._remediator:
            return self._remediator.clear_quarantine(server_id)
        return False

    def record_hardware_telemetry(
        self,
        server_id: str,
        cpu_temp_c: float,
        cpu_util_pct: float = 0.0,
        gpu_temp_c: Optional[float] = None,
        gpu_util_pct: Optional[float] = None,
        vram_used_mb: Optional[float] = None,
        vram_total_mb: Optional[float] = None,
        vram_usage_ratio: Optional[float] = None,
        power_draw_w: Optional[float] = None,
    ) -> None:
        """Ingest real-time physical silicon telemetry for a server and update fused temperature."""
        if not self._hardware_manager:
            return
        self._hardware_manager.record_telemetry(
            server_id=server_id,
            cpu_temp_c=cpu_temp_c,
            cpu_util_pct=cpu_util_pct,
            gpu_temp_c=gpu_temp_c,
            gpu_util_pct=gpu_util_pct,
            vram_used_mb=vram_used_mb,
            vram_total_mb=vram_total_mb,
            vram_usage_ratio=vram_usage_ratio,
            power_draw_w=power_draw_w,
        )
        with self._lock:
            for s in self.all_servers():
                if s.id == server_id:
                    s.temperature = self._hardware_manager.fuse_temperature(s.id, s.temperature)
                    break

    def hardware_status(self) -> dict:
        """Return diagnostic metrics for hardware silicon sensors."""
        if self._hardware_manager:
            return self._hardware_manager.telemetry_status()
        return {
            "enabled": False,
            "sensor_weight": getattr(self, "_hardware_sensor_weight", 0.0),
            "total_telemetry_updates": 0,
            "monitored_servers_count": 0,
            "servers": {},
        }


    
    

    def serve_admin(
        self,
        port: int = 9000,
        host: str = "127.0.0.1",
        auth_token: Optional[str] = None,
    ) -> int:
        """
        Start a lightweight HTTP admin API on the given port.

        auth_token: if set, every request must carry ``Authorization: Bearer <token>``
        (or ``X-Admin-Token``). Without a token the API is open, so it is protected
        against browser-driven attacks instead: requests with a foreign ``Host``
        header (DNS rebinding) and POSTs carrying an ``Origin`` header (cross-site
        form/fetch, CSRF) are rejected. Binding to a non-loopback host without a
        token logs a warning.
        """
        if self._admin_server is not None:
            raise RuntimeError("Admin server is already running.")

        cluster = self
        _loopback = host in ("127.0.0.1", "localhost", "::1")
        if auth_token is None and not _loopback:
            log.warning(
                "Admin API bound to %s WITHOUT auth_token: anyone who can reach it can "
                "evict servers and change health state. Pass serve_admin(auth_token=...).",
                host,
            )

        class _AdminHandler(http.server.BaseHTTPRequestHandler):
            timeout = 15   # the server handles requests one at a time: never wait forever

            def log_message(self, *args):
                pass

            def _guard(self) -> bool:
                """Return True if the request may proceed (else a response was sent)."""
                if auth_token is not None:
                    presented = self.headers.get("X-Admin-Token") or ""
                    authz = self.headers.get("Authorization") or ""
                    if authz.lower().startswith("bearer "):
                        presented = authz[7:].strip()
                    if not hmac.compare_digest(auth_token.encode(), presented.encode("utf-8", "replace")):
                        self._send_error("unauthorized", 401)
                        return False
                    return True
                if _loopback:
                    hostname = (self.headers.get("Host") or "").rsplit(":", 1)[0].strip("[]").lower()
                    if hostname not in ("127.0.0.1", "localhost", "::1", ""):
                        self._send_error("forbidden: unexpected Host header", 403)
                        return False
                if self.command == "POST" and self.headers.get("Origin"):
                    self._send_error("forbidden: cross-origin request", 403)
                    return False
                return True

            def _send_json(self, data: object, status: int = 200) -> None:
                body = json.dumps(data, indent=2).encode()
                try:
                    self.send_response(status)
                    self.send_header("Content-Type",   "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                except (BrokenPipeError, ConnectionResetError,
                        ConnectionAbortedError, OSError):
                    pass

            def _send_error(self, msg: str, status: int = 400) -> None:
                self._send_json({"error": msg}, status)

            def do_GET(self):
                if not self._guard():
                    return
                p = self.path.rstrip("/")
                if p == "/admin/health":
                    self._send_json(cluster.health_report())
                elif p == "/admin/servers":
                    self._send_json([
                        {
                            "id":             s.id,
                            "host":           s.host,
                            "port":           s.port,
                            "position":       s.position.value,
                            "temperature":    round(s.temperature, 4),
                            "weight":         s.weight,
                            "is_healthy":     s.metrics.is_healthy,
                            "avg_latency_ms": round(s.metrics.avg_response_ms, 2),
                            "error_rate":     round(s.metrics.error_rate, 4),
                            "rotation_count": s.rotation_count,
                        }
                        for s in cluster.all_servers()
                    ])
                elif p == "/admin/canary":
                    self._send_json(cluster.canary_status())
                elif p == "/admin/alerts":
                    self._send_json(cluster.alert_history(limit=20))
                else:
                    self._send_error("Unknown endpoint", 404)

            def do_POST(self):
                if not self._guard():
                    return
                parsed = urllib.parse.urlparse(self.path)
                path   = urllib.parse.unquote(parsed.path).rstrip("/")
                params = dict(urllib.parse.parse_qsl(parsed.query))

                if path.startswith("/admin/evict/"):
                    sid = path[len("/admin/evict/"):]
                    ok  = cluster.force_evict(sid)
                    if ok:
                        self._send_json({"evicted": sid})
                    else:
                        self._send_error(f"Server {sid!r} not in inner ring", 404)

                elif path.startswith("/admin/set_healthy/"):
                    sid     = path[len("/admin/set_healthy/"):]
                    healthy = params.get("healthy", "true").lower() != "false"
                    servers = {s.id: s for s in cluster.all_servers()}
                    if sid not in servers:
                        self._send_error(f"Unknown server {sid!r}", 404)
                        return
                    servers[sid].metrics.is_healthy = healthy
                    self._send_json({"server_id": sid, "is_healthy": healthy})

                elif path == "/admin/clear_affinity":
                    removed = cluster.clear_affinity()
                    self._send_json({"removed_bindings": removed})

                elif path.startswith("/admin/ramp/"):
                    sid = path[len("/admin/ramp/"):]
                    try:
                        ramp = cluster.start_traffic_ramp(
                            sid,
                            initial_weight=float(params.get("initial", 0.05)),
                            target_weight= float(params.get("target",  1.0)),
                            ramp_sec=      float(params.get("ramp_sec", 60.0)),
                        )
                        self._send_json(ramp.to_dict())
                    except (ValueError, OverflowError) as exc:
                        self._send_error(str(exc), 400)

                elif path.startswith("/admin/stop_ramp/"):
                    sid = path[len("/admin/stop_ramp/"):]
                    ok  = cluster.stop_traffic_ramp(sid)
                    self._send_json({"stopped": ok, "server_id": sid})

                else:
                    self._send_error("Unknown endpoint", 404)

        class _ReuseAdminServer(http.server.ThreadingHTTPServer):
            allow_reuse_address = True
            daemon_threads      = True

            def handle_error(self, request, client_address):   # client hang-ups are routine
                log.debug("HTTP client %s disconnected / errored", client_address)

        srv = _ReuseAdminServer((host, port), _AdminHandler)
        self._admin_port   = srv.server_address[1]
        self._admin_server = srv

        self._admin_thread = threading.Thread(
            target=srv.serve_forever,
            name="huddle-admin",
            daemon=True,
        )
        self._admin_thread.start()
        log.info(f"Admin API listening on http://{host}:{self._admin_port}/admin/")
        return self._admin_port

    def stop_admin(self) -> None:
        """
        Shut down the admin HTTP server started by serve_admin().

        Safe to call even if the admin server was never started.
        """
        if self._admin_server is not None:
            self._admin_server.shutdown()
            self._admin_server.server_close()
            self._admin_server = None
            self._admin_port   = None
        if self._admin_thread and self._admin_thread.is_alive():
            self._admin_thread.join(timeout=3.0)
            self._admin_thread = None
        log.info("Admin API stopped")

    
    

    def serve_dashboard(self, port: int = 8888, host: str = "127.0.0.1") -> int:
        """Start a real-time web dashboard on the given port."""
        if hasattr(self, "_dashboard_server") and self._dashboard_server is not None:
            raise RuntimeError("Dashboard server is already running.")

        cluster = self
        self._dashboard_stop = threading.Event()
        _stop_evt = self._dashboard_stop
        _DASHBOARD_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>HuddleCluster Dashboard</title>
<style>
  :root{--bg:#0f1117;--card:#1a1d27;--border:#2a2d3a;--text:#e2e8f0;
        --muted:#64748b;--green:#22c55e;--red:#ef4444;--amber:#f59e0b;
        --blue:#3b82f6;--purple:#a855f7}
  *{box-sizing:border-box;margin:0;padding:0}
  body{background:var(--bg);color:var(--text);font-family:
       system-ui,-apple-system,sans-serif;font-size:14px;padding:1.5rem}
  h1{font-size:1.25rem;font-weight:600;margin-bottom:1.25rem;
     display:flex;align-items:center;gap:.75rem}
  .dot{width:8px;height:8px;border-radius:50%;background:var(--green);
       animation:pulse 2s infinite}
  @keyframes pulse{0%,100%{opacity:1}50%{opacity:.4}}
  .grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(260px,1fr));
        gap:1rem;margin-bottom:1.25rem}
  .card{background:var(--card);border:1px solid var(--border);
        border-radius:.75rem;padding:1rem}
  .card h2{font-size:.75rem;font-weight:500;color:var(--muted);
           text-transform:uppercase;letter-spacing:.05em;margin-bottom:.75rem}
  .stat{font-size:1.75rem;font-weight:600;line-height:1}
  .stat-sub{font-size:.75rem;color:var(--muted);margin-top:.25rem}
  .ring{display:flex;flex-direction:column;gap:.5rem;margin-bottom:.75rem}
  .ring-label{font-size:.75rem;font-weight:500;color:var(--muted);
              margin-bottom:.25rem;text-transform:uppercase;letter-spacing:.05em}
  .server{background:var(--bg);border:1px solid var(--border);border-radius:.5rem;
          padding:.6rem .75rem;display:flex;align-items:center;gap:.5rem}
  .server-id{font-weight:500;flex:1;font-size:.8rem}
  .badge{font-size:.7rem;padding:.1rem .45rem;border-radius:.25rem;font-weight:500}
  .badge-inner{background:#14532d;color:#86efac}
  .badge-outer{background:#422006;color:#fed7aa}
  .badge-drain{background:#312e81;color:#a5b4fc}
  .temp-bar{height:4px;border-radius:2px;background:var(--border);width:80px;
            overflow:hidden;flex-shrink:0}
  .temp-fill{height:100%;border-radius:2px;transition:width .3s}
  .ms{font-size:.75rem;color:var(--muted);flex-shrink:0}
  .health{width:8px;height:8px;border-radius:50%;flex-shrink:0}
  .h-ok{background:var(--green)}
  .h-bad{background:var(--red)}
  table{width:100%;border-collapse:collapse;font-size:.8rem}
  th{text-align:left;padding:.4rem .6rem;color:var(--muted);font-weight:500;
     border-bottom:1px solid var(--border)}
  td{padding:.4rem .6rem;border-bottom:1px solid #1e2130}
  tr:last-child td{border-bottom:none}
  .ts{color:var(--muted);font-size:.7rem}
  #err{color:var(--red);font-size:.8rem;padding:.5rem 0;display:none}
</style>
</head>
<body>
<h1><span class="dot"></span>HuddleCluster &mdash; Live Dashboard</h1>
<div id="err">Connection lost. Reconnecting...</div>
<div class="grid" id="stats"></div>
<div class="grid">
  <div class="card" style="grid-column:1/-1">
    <h2>Servers</h2>
    <div id="servers"></div>
  </div>
</div>
<div class="grid">
  <div class="card" style="grid-column:1/-1">
    <h2>Recent Rotations</h2>
    <table id="rotations">
      <thead><tr><th>Server</th><th>Direction</th><th>Reason</th>
      <th>Temp</th><th>Time</th></tr></thead>
      <tbody></tbody>
    </table>
  </div>
</div>
<script>
function tempColor(t){
  if(t<0.3)return'#22c55e';
  if(t<0.6)return'#f59e0b';
  return'#ef4444';
}
const esc=v=>String(v).replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
function render(d){
  // Stats row
  document.getElementById('stats').innerHTML=`
    <div class="card"><h2>Status</h2>
      <div class="stat" style="color:${d.status==='healthy'?'#22c55e':'#ef4444'}">${esc(d.status)}</div>
      <div class="stat-sub">inner ${d.inner_count} / outer ${d.outer_count}</div>
    </div>
    <div class="card"><h2>Avg Temp (inner)</h2>
      <div class="stat">${(d.avg_inner_temp*100).toFixed(1)}%</div>
      <div class="stat-sub">max ${(d.max_inner_temp*100).toFixed(1)}%</div>
    </div>
    <div class="card"><h2>Fairness (Gini)</h2>
      <div class="stat">${d.fairness_score.toFixed(3)}</div>
      <div class="stat-sub">0=perfect, 1=one server</div>
    </div>
    <div class="card"><h2>Req/s</h2>
      <div class="stat">${d.requests_per_sec.toFixed(1)}</div>
      <div class="stat-sub">rotations ${d.total_rotations}</div>
    </div>
    <div class="card"><h2>Retries</h2>
      <div class="stat">${d.retry_stats.total_retries}</div>
      <div class="stat-sub">exhausted ${d.retry_stats.exhausted_retries}</div>
    </div>
    <div class="card"><h2>Canary Ramps</h2>
      <div class="stat">${d.canary_ramps.length}</div>
      <div class="stat-sub">${d.canary_ramps.map(r=>esc(r.server_id)+' '+esc(r.progress_pct)+'%').join(', ')||'none'}</div>
    </div>`;

  // Servers
  const inner=d.inner_ring.map(s=>`
    <div class="server">
      <span class="health ${s.is_healthy!==false?'h-ok':'h-bad'}"></span>
      <span class="server-id">${esc(s.id)}</span>
      <span class="badge badge-inner">inner</span>
      <span class="ms">${s.avg_latency_ms}ms</span>
      <div class="temp-bar"><div class="temp-fill"
        style="width:${(s.temp*100).toFixed(0)}%;background:${tempColor(s.temp)}"></div></div>
    </div>`).join('');
  const drain=(d.draining_ring||[]).map(s=>`
    <div class="server">
      <span class="health h-bad"></span>
      <span class="server-id">${esc(s.id)}</span>
      <span class="badge badge-drain">draining ${s.active_connections} conn</span>
    </div>`).join('');
  const outer=d.outer_ring.map(s=>`
    <div class="server">
      <span class="health ${s.cold_start?'h-bad':'h-ok'}"></span>
      <span class="server-id">${esc(s.id)}</span>
      <span class="badge badge-outer">outer</span>
      <span class="ms">${s.avg_latency_ms}ms</span>
    </div>`).join('');
  document.getElementById('servers').innerHTML=
    `<div class="ring-label">Inner</div><div class="ring">${inner||'<span style="color:var(--red)">empty</span>'}</div>`+
    (drain?`<div class="ring-label">Draining</div><div class="ring">${drain}</div>`:'')+
    `<div class="ring-label">Outer</div><div class="ring">${outer||'<em style="color:var(--muted)">none</em>'}</div>`;

  // Rotations
  const rows=(d.recent_rotations||[]).slice(-10).reverse().map(r=>`
    <tr><td>${esc(r.server_id)}</td><td>${esc(r.direction)}</td>
    <td>${esc(r.reason)}</td><td>${(r.temperature*100).toFixed(1)}%</td>
    <td class="ts">recent</td></tr>`).join('');
  document.querySelector('#rotations tbody').innerHTML=rows||
    '<tr><td colspan="5" style="color:var(--muted)">No rotations yet</td></tr>';
}

const src=new EventSource('/dashboard/stream');
src.onmessage=e=>{
  document.getElementById('err').style.display='none';
  try{render(JSON.parse(e.data))}catch(ex){console.error(ex)}
};
src.onerror=()=>{document.getElementById('err').style.display='block'};
</script>
</body>
</html>"""

        class _DashHandler(http.server.BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                if self.path in ("/", "/dashboard"):
                    body = _DASHBOARD_HTML.encode()
                    self.send_response(200)
                    self.send_header("Content-Type",   "text/html; charset=utf-8")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)

                elif self.path == "/dashboard/stream":
                    self.send_response(200)
                    self.send_header("Content-Type",  "text/event-stream")
                    self.send_header("Cache-Control", "no-cache")
                    self.send_header("Connection",    "keep-alive")
                    self.send_header("X-Accel-Buffering", "no")
                    self.end_headers()
                    try:
                        while not _stop_evt.is_set():
                            report = cluster.health_report()
                            payload = json.dumps(report)
                            msg = f"data: {payload}\n\n"
                            self.wfile.write(msg.encode())
                            self.wfile.flush()
                            _stop_evt.wait(2.0)
                    except (BrokenPipeError, ConnectionResetError,
                            ConnectionAbortedError, OSError):
                        pass

                elif self.path == "/dashboard/snapshot":
                    body = json.dumps(cluster.health_report(), indent=2).encode()
                    self.send_response(200)
                    self.send_header("Content-Type",   "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)

                else:
                    self.send_response(404)
                    self.end_headers()

        class _ReuseServer(http.server.ThreadingHTTPServer):
            allow_reuse_address = True
            daemon_threads      = True

            def handle_error(self, request, client_address):   # client hang-ups are routine
                log.debug("HTTP client %s disconnected / errored", client_address)     # one SSE viewer must not block everyone else

        srv = _ReuseServer((host, port), _DashHandler)
        actual_port = srv.server_address[1]

        self._dashboard_server = srv
        self._dashboard_port   = actual_port
        self._dashboard_thread = threading.Thread(
            target=srv.serve_forever,
            name="huddle-dashboard",
            daemon=True,
        )
        self._dashboard_thread.start()
        log.info(
            f"Dashboard listening on http://{host}:{actual_port}/ "
            f"(SSE stream: /dashboard/stream)"
        )
        return actual_port

    def stop_dashboard(self) -> None:
        """
        Shut down the dashboard HTTP server started by serve_dashboard().

        Safe to call even if the dashboard was never started.
        """
        srv = getattr(self, "_dashboard_server", None)
        evt = getattr(self, "_dashboard_stop", None)
        if evt is not None:
            evt.set()          # lets open SSE streams finish so shutdown() cannot hang
        if srv is not None:
            srv.shutdown()
            srv.server_close()
            self._dashboard_server = None
            self._dashboard_port   = None
        t = getattr(self, "_dashboard_thread", None)
        if t and t.is_alive():
            t.join(timeout=3.0)
            self._dashboard_thread = None
        log.info("Dashboard stopped")

    def _fire_alert(
        self,
        event:     str,
        level:     str,
        server_id: Optional[str] = None,
        data:      Optional[dict] = None,
    ) -> None:
        """Enqueue an alert for async delivery to configured webhook URLs."""
        if not self._alert_webhooks or event not in self._alert_on:
            return

        alert = AlertEvent(
            event=event,
            level=level,
            timestamp=time.time(),
            server_id=server_id,
            data=data or {},
        )
        self._alert_history.append(alert)

        try:
            self._alert_queue.put_nowait(alert)
        except _queue.Full:
            log.warning(
                "Alert queue full (%d pending); dropping %r alert.",
                self._alert_queue.qsize(), event,
            )

    def _alert_delivery_loop(self) -> None:
        """Background thread: drain the alert queue and POST to each webhook."""
        while True:
            try:
                alert = self._alert_queue.get(timeout=1.0)
            except _queue.Empty:
                if not self._running:
                    break
                continue

            if alert is None:
                while not self._alert_queue.empty():
                    item = self._alert_queue.get_nowait()
                    if item is not None:
                        self._deliver_alert(item)
                break

            self._deliver_alert(alert)
            self._alert_queue.task_done()

    def _deliver_alert(self, alert: AlertEvent) -> None:
        """POST one alert to every configured webhook URL."""
        payload = json.dumps(alert.to_dict()).encode("utf-8")
        headers = {"Content-Type": "application/json", **self._alert_headers}

        for url in self._alert_webhooks:
            try:
                req = urllib.request.Request(
                    url, data=payload, headers=headers, method="POST"
                )
                with urllib.request.urlopen(req, timeout=self._alert_timeout):
                    pass
                log.debug("Alert %r delivered to %r", alert.event, url)
            except urllib.error.HTTPError as exc:
                log.warning(
                    "Alert delivery HTTP error to %r: %s %s",
                    url, exc.code, exc.reason,
                )
            except Exception as exc:
                log.warning("Alert delivery to %r failed: %s", url, exc)

    def alert_history(self, limit: int = 20) -> list:
        """Return the most recent alerts as a list of dicts."""
        return [a.to_dict() for a in list(self._alert_history)[-limit:]]

    
    

    def save_state(self, path: Optional[str] = None) -> str:
        """Serialize cluster state to a JSON file."""
        target = path or self._state_file
        if not target:
            raise ValueError(
                "No state file path given. Pass a path or set "
                "state_file= in the constructor."
            )

        with self._lock:
            servers_data: dict = {}
            for s in self.all_servers():
                servers_data[s.id] = {
                    "temperature":           s.temperature,
                    "avg_response_ms":       s.metrics.avg_response_ms,
                    "error_rate":            s.metrics.error_rate,
                    "latency_anomaly_score": s.metrics.latency_anomaly_score,
                    "rotation_count":        s.rotation_count,
                    "total_inner_time":      s.total_inner_time,
                    "total_outer_time":      s.total_outer_time,
                    "histogram_samples":     list(s.metrics._histogram_window),
                }
            state = {
                "version":        __version__,
                "saved_at":       time.time(),
                "heat_threshold": self.heat_threshold,
                "servers":        servers_data,
            }

        tmp_path = None
        with self._state_write_lock:
            try:
                target_dir = os.path.dirname(os.path.abspath(target))
                os.makedirs(target_dir, exist_ok=True)
                import tempfile as _tempfile
                with _tempfile.NamedTemporaryFile(
                    mode="w",
                    suffix=".tmp",
                    dir=target_dir,
                    delete=False,
                    encoding="utf-8",
                ) as fh:
                    tmp_path = fh.name
                    json.dump(state, fh, indent=2)
                    fh.flush()
                    os.fsync(fh.fileno())
                os.replace(tmp_path, target)
                tmp_path = None
            except Exception:
                if tmp_path and os.path.exists(tmp_path):
                    try:
                        os.remove(tmp_path)
                    except OSError:
                        pass
                raise

        log.info(f"State saved to {target!r} ({len(servers_data)} servers)")
        return target

    def load_state(self, path: Optional[str] = None) -> int:
        """Restore cluster state from a JSON file written by save_state()."""
        target = path or self._state_file
        if not target:
            raise ValueError(
                "No state file path given. Pass a path or set "
                "state_file= in the constructor."
            )

        if not os.path.exists(target):
            log.info(f"No state file at {target!r}; starting fresh.")
            return 0

        with open(target, "r", encoding="utf-8") as fh:
            state = json.load(fh)

        servers_data: dict = state.get("servers", {})
        restored = 0

        with self._lock:
            current: dict = {s.id: s for s in self.all_servers()}

            for sid, data in servers_data.items():
                s = current.get(sid)
                if s is None or not isinstance(data, dict):
                    log.debug(f"load_state: server {sid!r} not in cluster or malformed; skipped.")
                    continue

                def _sf(val: Any, default: float = 0.0, lo: float = 0.0, hi: Optional[float] = None) -> float:
                    try:
                        f = float(val)
                    except (TypeError, ValueError):
                        return default
                    if not math.isfinite(f):
                        return default
                    if f < lo:
                        f = lo
                    if hi is not None and f > hi:
                        f = hi
                    return f

                def _si(val: Any, default: int = 0) -> int:
                    try:
                        return max(0, int(val))
                    except (TypeError, ValueError):
                        return default

                s.temperature                   = _sf(data.get("temperature", 0.0), 0.0, 0.0, 1.0)
                s.metrics.avg_response_ms       = _sf(data.get("avg_response_ms", 0.0), 0.0, 0.0, None)
                s.metrics.error_rate            = _sf(data.get("error_rate", 0.0), 0.0, 0.0, 1.0)
                s.metrics.latency_anomaly_score = _sf(data.get("latency_anomaly_score", 0.0), 0.0, 0.0, 1.0)
                s.rotation_count                = _si(data.get("rotation_count", 0), 0)
                s.total_inner_time              = _sf(data.get("total_inner_time", 0.0), 0.0, 0.0, None)
                s.total_outer_time              = _sf(data.get("total_outer_time", 0.0), 0.0, 0.0, None)

                raw_samples = data.get("histogram_samples", [])
                samples = []
                if isinstance(raw_samples, list):
                    for v in raw_samples:
                        sv = _sf(v, -1.0, 0.0, None)
                        if sv >= 0.0:
                            samples.append(sv)
                s.metrics._histogram_window.clear()
                s.metrics._histogram_window.extend(samples)

                s.metrics._latency_window.clear()
                s.metrics._latency_window.extend(samples[-10:])

                restored += 1
                log.debug(
                    f"load_state: restored {sid!r} "
                    f"(temp={s.temperature:.3f}, "
                    f"avg_ms={s.metrics.avg_response_ms:.1f})"
                )

        log.info(
            f"State loaded from {target!r} "
            f"({restored}/{len(servers_data)} servers restored)"
        )
        return restored


    def fairness_score(self) -> float:
        """Gini coefficient measuring inner-ring server dwell-time fairness."""
        servers = self.inner_servers()
        if len(servers) < 2:
            return 0.0
        times = [s.total_inner_time for s in servers]
        total = sum(times)
        if total == 0:
            return 0.0
        mean_t = statistics.mean(times)
        if mean_t == 0:
            return 0.0
        deviation = sum(abs(t - mean_t) for t in times)
        return deviation / (2 * len(times) * mean_t)

    def health_report(self) -> dict:
        """
        Snapshot of cluster state -- expose via /huddle/health endpoint.

        Each inner-ring server now includes a full latency_histogram dict
        with p50/p75/p90/p95/p99/p999 in milliseconds.
        """
        with self._lock:
            inner = list(self._inner_ring)
            outer = list(self._outer_ring)

        inner_temps = [s.temperature for s in inner]
        return {
            "status":        "degraded" if len(inner) < self.min_inner_size else "healthy",
            "inner_ring": [
                {
                    "id":               s.id,
                    "weight":           s.weight,
                    "tags":             s.tags,
                    "temp":             round(s.temperature, 4),
                    "rotations":        s.rotation_count,
                    "inner_time_sec":   round(s.total_inner_time, 2),
                    "avg_latency_ms":   round(s.metrics.avg_response_ms, 2),
                    "p95_latency_ms":   round(s.metrics.p95_latency(), 2),
                    "anomaly_score":    round(s.metrics.latency_anomaly_score, 4),
                    "latency_histogram": s.metrics.latency_histogram(),
                }
                for s in inner
            ],
            "outer_ring": [
                {
                    "id":             s.id,
                    "weight":         s.weight,
                    "tags":           s.tags,
                    "temp":           round(s.temperature, 4),
                    "outer_time_sec": round(s.total_outer_time, 2),
                    "avg_latency_ms": round(s.metrics.avg_response_ms, 2),
                    "cold_start":     s.is_cold_start(),
                }
                for s in outer
            ],
            "draining_ring": [
                {
                    "id":                  s.id,
                    "active_connections":  s.metrics.active_connections,
                    "drain_elapsed_sec":   round(time.monotonic() - start, 2),
                    "drain_timeout_sec":   self._ws_drain_timeout,
                    "reason":              reason.value,
                }
                for s, start, reason in self._draining_servers.values()
            ],
            "inner_count":      len(inner),
            "outer_count":      len(outer),
            "total_servers":    len(inner) + len(outer),
            "avg_inner_temp":   round(statistics.mean(inner_temps), 4) if inner_temps else 0,
            "max_inner_temp":   round(max(inner_temps), 4) if inner_temps else 0,
            "fairness_score":   round(self.fairness_score(), 4),
            "total_rotations":  sum(s.rotation_count for s in inner + outer),
            "requests_per_sec": round(statistics.mean(self._rps_window), 2) if self._rps_window else 0.0,
            "requests_total":   sum(self._rps_window) if self._rps_window else 0,
            "affinity_bindings": len(self._affinity_map),
            "retry_stats":        dict(self._retry_stats),
            "state_file":         self._state_file,
            "checkpoint_interval_sec": self._checkpoint_interval,
            "canary_ramps":       self.canary_status(),
            "health_checker": {
                "enabled":        self._health_check_path is not None,
                "path":           self._health_check_path,
                "interval_sec":   self._health_check_interval,
                "timeout_sec":    self._health_check_timeout,
                "failure_threshold": self._health_check_failures,
                "servers":        self.health_check_status(),
            },
            "canary_prober":      self.canary_probe_status(),
            "hedging":            self.hedging_status(),
            "llm":                self.llm_status(),
            "ebpf":               self.ebpf_status(),
            "remediation":        self.remediation_status(),
            "hardware_sensors":   self.hardware_status(),
            "alerts": {
                "webhooks_configured": len(self._alert_webhooks),
                "events_monitored":    sorted(self._alert_on),
                "history_count":       len(self._alert_history),
                "recent":              self.alert_history(limit=5),
            },
            "recent_rotations": [
                {
                    "server_id":   e.server_id,
                    "direction":   e.direction,
                    "reason":      e.reason,
                    "temperature": e.temperature,
                }
                for e in list(self._rotation_log)[-10:]
            ],
        }


    def prometheus_metrics(self) -> str:
        """v1.3.0 -- Prometheus text exposition format for /metrics endpoint."""
        def _esc(val: Any) -> str:
            return str(val).replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")

        def _label_key(k: Any) -> Optional[str]:
            ks = "".join(c if (c.isalnum() or c == "_") else "_" for c in str(k))
            if not ks or ks[0].isdigit() or ks in ("server", "ring"):
                return None
            return ks

        lines = [
            "# HELP huddle_server_temperature EMA temperature score (0=cool, 1=hot)",
            "# TYPE huddle_server_temperature gauge",
        ]
        for s in self.all_servers():
            parts = []
            for k, v in s.tags.items():
                lk = _label_key(k)
                if lk:
                    parts.append(f',{lk}="{_esc(v)}"')
            tag_labels = "".join(parts)
            lines.append(
                f'huddle_server_temperature{{server="{_esc(s.id)}",ring="{_esc(s.position.value)}"{tag_labels}}} '
                f"{s.temperature:.4f}"
            )
        lines += [
            "",
            "# HELP huddle_server_avg_latency_ms Rolling average response latency",
            "# TYPE huddle_server_avg_latency_ms gauge",
        ]
        for s in self.all_servers():
            lines.append(
                f'huddle_server_avg_latency_ms{{server="{s.id}"}} {s.metrics.avg_response_ms:.2f}'
            )
        lines += [
            "",
            "# HELP huddle_server_p50_latency_ms Per-server P50 latency (1000-sample window)",
            "# TYPE huddle_server_p50_latency_ms gauge",
        ]
        for s in self.all_servers():
            lines.append(
                f'huddle_server_p50_latency_ms{{server="{s.id}"}} {s.metrics.p50_latency():.2f}'
            )
        lines += [
            "",
            "# HELP huddle_server_p95_latency_ms Per-server P95 latency (1000-sample window)",
            "# TYPE huddle_server_p95_latency_ms gauge",
        ]
        for s in self.all_servers():
            lines.append(
                f'huddle_server_p95_latency_ms{{server="{s.id}"}} {s.metrics.p95_latency():.2f}'
            )
        lines += [
            "",
            "# HELP huddle_server_p99_latency_ms Per-server P99 latency (1000-sample window)",
            "# TYPE huddle_server_p99_latency_ms gauge",
        ]
        for s in self.all_servers():
            lines.append(
                f'huddle_server_p99_latency_ms{{server="{s.id}"}} {s.metrics.p99_latency():.2f}'
            )
        lines += [
            "",
            "# HELP huddle_server_anomaly_score Relative latency anomaly (0=normal,1=max)",
            "# TYPE huddle_server_anomaly_score gauge",
        ]
        for s in self.all_servers():
            lines.append(
                f'huddle_server_anomaly_score{{server="{s.id}"}} {s.metrics.latency_anomaly_score:.4f}'
            )
        lines += [
            "",
            "# HELP huddle_server_rotations_total Total ring rotation count",
            "# TYPE huddle_server_rotations_total counter",
        ]
        for s in self.all_servers():
            lines.append(
                f'huddle_server_rotations_total{{server="{s.id}"}} {s.rotation_count}'
            )
        lines += [
            "",
            "# HELP huddle_cluster_inner_count Number of active inner-ring servers",
            "# TYPE huddle_cluster_inner_count gauge",
            f"huddle_cluster_inner_count {len(self._inner_ring)}",
            "",
            "# HELP huddle_cluster_fairness_gini Inner-ring Gini fairness (0=fair)",
            "# TYPE huddle_cluster_fairness_gini gauge",
            f"huddle_cluster_fairness_gini {self.fairness_score():.4f}",
            "",
            "# HELP huddle_cluster_heat_threshold Current eviction threshold",
            "# TYPE huddle_cluster_heat_threshold gauge",
            f"huddle_cluster_heat_threshold {self.heat_threshold:.3f}",
            "",
        ]
        if self._p95_window:
            p95 = statistics.median(self._p95_window)
            lines += [
                "# HELP huddle_cluster_p95_latency_ms Cluster-wide P95 latency estimate",
                "# TYPE huddle_cluster_p95_latency_ms gauge",
                f"huddle_cluster_p95_latency_ms {p95:.2f}",
                "",
            ]
        if self._gossip_agent:
            peers = list(self._gossip_agent.peer_states().keys())
            lines += [
                "# HELP huddle_gossip_peer_count Known gossip peers",
                "# TYPE huddle_gossip_peer_count gauge",
                f"huddle_gossip_peer_count {len(peers)}",
                "",
            ]

        rps = statistics.mean(self._rps_window) if self._rps_window else 0.0
        lines += [
            "# HELP huddle_cluster_requests_per_second Routing throughput",
            "# TYPE huddle_cluster_requests_per_second gauge",
            f"huddle_cluster_requests_per_second {rps:.2f}",
            "",
            "# HELP huddle_cluster_retries_total Extra attempts after first failure",
            "# TYPE huddle_cluster_retries_total counter",
            f"huddle_cluster_retries_total {self._retry_stats['total_retries']}",
            "",
            "# HELP huddle_cluster_retries_successful_total Retries that eventually succeeded",
            "# TYPE huddle_cluster_retries_successful_total counter",
            f"huddle_cluster_retries_successful_total {self._retry_stats['successful_retries']}",
            "",
            "# HELP huddle_cluster_retries_exhausted_total Requests where all retries failed",
            "# TYPE huddle_cluster_retries_exhausted_total counter",
            f"huddle_cluster_retries_exhausted_total {self._retry_stats['exhausted_retries']}",
            "",
        ]
        if self._canary_probe_path:
            lines += [
                "# HELP huddle_canary_probes_total Total synthetic canary probes sent",
                "# TYPE huddle_canary_probes_total counter",
                f"huddle_canary_probes_total {self._canary_probes_total}",
                "",
                "# HELP huddle_canary_probes_failed_total Total synthetic canary probe failures",
                "# TYPE huddle_canary_probes_failed_total counter",
                f"huddle_canary_probes_failed_total {self._canary_probes_failed}",
                "",
                "# HELP huddle_canary_last_probe_ms Latency of most recent canary probe",
                "# TYPE huddle_canary_last_probe_ms gauge",
                f"huddle_canary_last_probe_ms {self._canary_last_probe_ms:.2f}",
                "",
            ]
        lines += [
            "# HELP huddle_hedging_total_requests Total requests processed via hedging gateway",
            "# TYPE huddle_hedging_total_requests counter",
            f"huddle_hedging_total_requests {self._hedging_total_requests}",
            "",
            "# HELP huddle_hedging_hedged_requests_total Total speculative backup requests sent",
            "# TYPE huddle_hedging_hedged_requests_total counter",
            f"huddle_hedging_hedged_requests_total {self._hedging_hedged_requests}",
            "",
            "# HELP huddle_hedging_wins_total Speculative requests that finished faster than primary",
            "# TYPE huddle_hedging_wins_total counter",
            f"huddle_hedging_wins_total {self._hedging_wins}",
            "",
            "# HELP huddle_hedging_throttled_total Hedging requests suppressed by budget ratio safeguard",
            "# TYPE huddle_hedging_throttled_total counter",
            f"huddle_hedging_throttled_total {self._hedging_throttled}",
            "",
            "# HELP huddle_llm_total_tokens_routed Total prompt and completion tokens routed",
            "# TYPE huddle_llm_total_tokens_routed counter",
            f"huddle_llm_total_tokens_routed {self._total_tokens_routed}",
            "",
            "# HELP huddle_llm_total_requests Total LLM inference requests handled",
            "# TYPE huddle_llm_total_requests counter",
            f"huddle_llm_total_requests {self._total_llm_requests}",
            "",
        ]
        for s in self.all_servers():
            lines.append(
                f'huddle_server_ttft_avg_ms{{server="{s.id}"}} {s.metrics.avg_ttft_ms:.2f}'
            )
            lines.append(
                f'huddle_server_ttft_p95_ms{{server="{s.id}"}} {s.metrics.ttft_p95():.2f}'
            )
            lines.append(
                f'huddle_server_itl_avg_ms{{server="{s.id}"}} {s.metrics.avg_itl_ms:.2f}'
            )
        lines.append("")
        if self._ebpf_dataplane:
            ebpf_stats = self._ebpf_dataplane.telemetry_status()
            lines += [
                "# HELP huddle_ebpf_active_servers Active backend servers programmed in Linux eBPF map",
                "# TYPE huddle_ebpf_active_servers gauge",
                f"huddle_ebpf_active_servers {ebpf_stats['active_server_count']}",
                "",
                "# HELP huddle_ebpf_packets_forwarded_total Total packets forwarded by eBPF data plane",
                "# TYPE huddle_ebpf_packets_forwarded_total counter",
                f"huddle_ebpf_packets_forwarded_total {ebpf_stats['total_packets_forwarded']}",
                "",
            ]
        if self._remediator:
            rem_stats = self._remediator.telemetry_status()
            lines += [
                "# HELP huddle_remediation_actions_total Total self-healing remediation actions triggered",
                "# TYPE huddle_remediation_actions_total counter",
                f"huddle_remediation_actions_total {rem_stats['total_actions']}",
                "",
                "# HELP huddle_remediation_success_total Successful self-healing remediation actions",
                "# TYPE huddle_remediation_success_total counter",
                f"huddle_remediation_success_total {rem_stats['successful_actions']}",
                "",
                "# HELP huddle_remediation_failures_total Failed self-healing remediation actions",
                "# TYPE huddle_remediation_failures_total counter",
                f"huddle_remediation_failures_total {rem_stats['failed_actions']}",
                "",
                "# HELP huddle_remediation_quarantined_servers Active servers currently in quarantine",
                "# TYPE huddle_remediation_quarantined_servers gauge",
                f"huddle_remediation_quarantined_servers {rem_stats['quarantined_count']}",
                "",
            ]
        if self._hardware_manager:
            hw_stats = self._hardware_manager.telemetry_status()
            lines += [
                "# HELP huddle_hardware_telemetry_updates_total Total hardware silicon sensor readings ingested",
                "# TYPE huddle_hardware_telemetry_updates_total counter",
                f"huddle_hardware_telemetry_updates_total {hw_stats['total_telemetry_updates']}",
                "",
            ]
            for s_id, s_data in hw_stats["servers"].items():
                lines.append(f'huddle_server_cpu_temp_celsius{{server="{s_id}"}} {s_data["cpu_temp_c"]:.1f}')
                if s_data["gpu_temp_c"] is not None:
                    lines.append(f'huddle_server_gpu_temp_celsius{{server="{s_id}"}} {s_data["gpu_temp_c"]:.1f}')
                lines.append(f'huddle_server_hardware_stress{{server="{s_id}"}} {s_data["thermal_stress"]:.4f}')
            lines.append("")
        return "\n".join(lines)

    def all_servers(self) -> list[Server]:
        """Return all registered servers (inner + draining + outer ring). Thread-safe."""
        with self._lock:
            draining = [s for s, _, _ in self._draining_servers.values()]
            return list(self._inner_ring) + draining + list(self._outer_ring)

    def inner_servers(self) -> list[Server]:
        """Return active inner-ring servers in current round-robin order. Thread-safe."""
        with self._lock:
            return list(self._inner_ring)

    def outer_servers(self) -> list[Server]:
        """Return resting outer-ring servers sorted by temperature (coolest first). Thread-safe."""
        with self._lock:
            return list(self._outer_ring)

    def __repr__(self) -> str:
        return (
            f"HuddleCluster("
            f"inner={len(self._inner_ring)}, "
            f"outer={len(self._outer_ring)}, "
            f"running={self._running})"
        )


class AdaptiveThresholdController:
    """v1.3.0 -- Auto-adjusts heat/cool thresholds based on cluster P95 history."""

    def __init__(
        self,
        base_heat:           float = 0.55,
        base_cool:           float = 0.30,
        max_delta:           float = 0.10,
        window_size:         int   = 20,
        adaptation_interval: float = 5.0,
    ):
        self.base_heat           = base_heat
        self.base_cool           = base_cool
        self.max_delta           = max_delta
        self.window_size         = window_size
        self.adaptation_interval = adaptation_interval

        self._p95_window:  deque = deque(maxlen=window_size)
        self._current_heat = base_heat
        self._current_cool   = base_cool
        self._last_adapted   = time.monotonic()
        self._lock           = threading.Lock()

    def record_p95(self, p95_ms: float) -> None:
        with self._lock:
            self._p95_window.append(p95_ms)

    def maybe_adapt(self) -> tuple:
        now = time.monotonic()
        with self._lock:
            if (now - self._last_adapted) < self.adaptation_interval:
                return self._current_heat, self._current_cool

            if len(self._p95_window) < self.window_size:
                return self._current_heat, self._current_cool

            window   = list(self._p95_window)
            half     = max(1, len(window) // 2)
            baseline = statistics.median(window[:half])
            recent   = statistics.median(window[-max(3, half//2):])
            ratio    = recent / max(baseline, 1.0)

            if ratio > 1.5:
                adjustment = self.max_delta
            elif ratio < 0.7:
                adjustment = -self.max_delta
            else:
                t          = (ratio - 0.7) / 0.8
                adjustment = (t * 2 - 1) * self.max_delta

            new_heat = max(0.35, min(0.85, self.base_heat + adjustment))
            new_cool = max(0.10, min(new_heat - 0.15, self.base_cool + adjustment * 0.5))

            if abs(new_heat - self._current_heat) > 0.01:
                log.info(
                    f"Adaptive thresholds: heat {self._current_heat:.2f}->"
                    f"{new_heat:.2f}, cool {self._current_cool:.2f}->{new_cool:.2f} "
                    f"(P95 ratio={ratio:.2f}, baseline={baseline:.1f}ms, recent={recent:.1f}ms)"
                )
            self._current_heat = new_heat
            self._current_cool = new_cool
            self._last_adapted = now

        return self._current_heat, self._current_cool

    @property
    def heat_threshold(self) -> float:
        return self._current_heat

    @property
    def cool_threshold(self) -> float:
        return self._current_cool


class GossipAgent:
    """v1.3.0 -- Lightweight UDP multicast gossip for distributed temperature sharing."""

    MULTICAST_GROUP   = "224.0.0.251"
    DEFAULT_PORT      = 9999
    MAX_MESSAGE_BYTES = 4096
    MAX_PEERS         = 1024
    PEER_TTL_SEC      = 60.0

    def __init__(
        self,
        node_id:            str,
        gossip_port:        int   = DEFAULT_PORT,
        broadcast_interval: float = 2.0,
        ttl:                int   = 1,
    ):
        self.node_id            = node_id
        self.gossip_port        = gossip_port
        self.broadcast_interval = broadcast_interval
        self.ttl                = ttl

        self._cluster:     Optional["HuddleCluster"] = None
        self._peer_states: dict                       = {}
        self._peer_seen:   dict                       = {}
        self._running      = False
        self._lock         = threading.Lock()
        self._recv_thread: Optional[threading.Thread] = None
        self._send_thread: Optional[threading.Thread] = None

    def start(self, cluster: "HuddleCluster") -> None:
        self._cluster = cluster
        self._running = True
        self._recv_thread = threading.Thread(
            target=self._recv_loop, daemon=True, name="huddle-gossip-recv"
        )
        self._send_thread = threading.Thread(
            target=self._send_loop, daemon=True, name="huddle-gossip-send"
        )
        self._recv_thread.start()
        self._send_thread.start()
        log.info(f"GossipAgent started: node={self.node_id!r}, port={self.gossip_port}")

    def stop(self) -> None:
        self._running = False
        log.info("GossipAgent stopped")

    def _ingest(self, data: bytes) -> None:
        """Validate one UDP gossip datagram and record it (bounded, expiring table)."""
        try:
            msg = json.loads(data.decode())
        except (ValueError, UnicodeDecodeError):
            return
        if not isinstance(msg, dict):
            return
        nid     = msg.get("node_id", "")
        servers = msg.get("servers", [])
        if not (
            isinstance(nid, str) and 0 < len(nid) <= 128
            and nid != self.node_id and isinstance(servers, list)
        ):
            return
        now = time.monotonic()
        with self._lock:
            self._peer_seen[nid] = now
            self._peer_states[nid] = servers[:256]
            # unauthenticated UDP: expire silent peers and cap the table
            for stale in [k for k, t in self._peer_seen.items() if now - t > self.PEER_TTL_SEC]:
                self._peer_seen.pop(stale, None)
                self._peer_states.pop(stale, None)
            while len(self._peer_states) > self.MAX_PEERS:
                oldest = min(self._peer_seen, key=self._peer_seen.get)
                self._peer_seen.pop(oldest, None)
                self._peer_states.pop(oldest, None)

    def peer_states(self) -> dict:
        with self._lock:
            return dict(self._peer_states)

    def _build_message(self) -> bytes:
        if self._cluster is None:
            return b""
        servers = [
            {"id": s.id, "temp": round(s.temperature, 4),
             "avg_ms": round(s.metrics.avg_response_ms, 2), "pos": s.position.value}
            for s in self._cluster.inner_servers()
        ]
        return json.dumps({"node_id": self.node_id, "servers": servers}).encode()

    def _send_loop(self) -> None:
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
            sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL, self.ttl)
            while self._running:
                try:
                    data = self._build_message()
                    if data:
                        sock.sendto(data, (self.MULTICAST_GROUP, self.gossip_port))
                except Exception as e:
                    log.debug(f"Gossip send error: {e}")
                time.sleep(self.broadcast_interval)
        finally:
            sock.close()

    def _recv_loop(self) -> None:
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock.settimeout(1.0)
            try:
                sock.bind(("", self.gossip_port))
                mreq = struct.pack("4sL", socket.inet_aton(self.MULTICAST_GROUP), socket.INADDR_ANY)
                sock.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, mreq)
            except OSError as e:
                log.warning(f"GossipAgent cannot join multicast (non-fatal): {e}")
                return
            while self._running:
                try:
                    data, _ = sock.recvfrom(self.MAX_MESSAGE_BYTES)
                    self._ingest(data)
                except socket.timeout:
                    pass
                except Exception as e:
                    log.debug(f"Gossip recv error: {e}")
        finally:
            sock.close()


def create_cluster(
    server_addresses: list[tuple[str, str, int]],
    **kwargs,
) -> HuddleCluster:
    """Convenience factory."""
    cluster = HuddleCluster(**kwargs)
    for idx, addr in enumerate(server_addresses):  # noqa: E501
        sid    = addr[0]
        host   = addr[1]
        port   = addr[2]
        weight = float(addr[3]) if len(addr) > 3 else 1.0
        tags   = addr[4] if len(addr) > 4 else {}
        s      = Server(id=sid, host=host, port=port, weight=weight, tags=tags)
        cluster.add_server(s, force_inner=(idx < cluster.max_inner_size))
    return cluster


if __name__ == "__main__":
    from time import sleep

    print(f"HuddleCluster v{__version__} demo")

    cluster = create_cluster([
        ("s1", "127.0.0.1", 8001),
        ("s2", "127.0.0.1", 8002),
        ("s3", "127.0.0.1", 8003),
        ("s4", "127.0.0.1", 8004),
    ])
    cluster.start()

    try:
        for i in range(30):
            with cluster.get_server_context() as server:
                if server:
                    if server.id == "s2" and i > 10:
                        sleep(0.08)
                    else:
                        sleep(0.015)
                    print(f"[{i:02d}] → {server.id}  temp={server.temperature:.3f}  "
                          f"avg_ms={server.metrics.avg_response_ms:.1f}")

    except KeyboardInterrupt:
        pass
    finally:
        cluster.stop()