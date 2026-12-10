"""
Central coordinator (MasterNode) managing node enrollment, heartbeats, RBAC, and HTTP API.
"""

from __future__ import annotations

import http.server
import ipaddress
import json
import math
import os
import tempfile
import logging
import re
import threading
import time
from dataclasses import asdict, dataclass, field
from typing import Any, Callable, Dict, List, Optional
from huddle_cluster_pkg.auth import JWTManager, JWTAuthError, JWTExpiredError, TokenClaims  # noqa: F401  (re-exported)
from huddle_cluster_pkg.cluster_plugin import PluginRegistry, HuddlePlugin, WebhookAlertPlugin  # noqa: F401  (re-exported)

logger = logging.getLogger(__name__)

_ClusterSchedulerType = None

_NODE_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:\-]{0,127}$")
_HOSTNAME_RE = re.compile(
    r"^(?=.{1,253}$)[A-Za-z0-9]([A-Za-z0-9\-]{0,61}[A-Za-z0-9])?"
    r"(\.[A-Za-z0-9]([A-Za-z0-9\-]{0,61}[A-Za-z0-9])?)*$"
)
_MAX_METADATA_BYTES = 16 * 1024
_MAX_METRIC_KEYS = 64


def _sanitize_metrics(raw: Any) -> Dict[str, Any]:
    """
    Heartbeat metrics are agent-controlled and rendered in the dashboard, so keep
    only a bounded flat dict of short keys with bool / finite-number / short-str
    values (json.loads happily yields NaN and Infinity).
    """
    if not isinstance(raw, dict):
        return {}
    out: Dict[str, Any] = {}
    for key, val in raw.items():
        if len(out) >= _MAX_METRIC_KEYS:
            break
        if not isinstance(key, str) or not 0 < len(key) <= 64:
            continue
        if isinstance(val, bool):
            out[key] = val
        elif isinstance(val, (int, float)):
            if math.isfinite(val):
                out[key] = val
        elif isinstance(val, str):
            out[key] = val[:256]
    return out


def _valid_address(address: str) -> bool:
    """True for an IP literal or an RFC-1123 hostname (no spaces, paths, schemes)."""
    try:
        ipaddress.ip_address(address)
        return True
    except ValueError:
        return bool(_HOSTNAME_RE.match(address))


def _get_scheduler_class():
    global _ClusterSchedulerType
    if _ClusterSchedulerType is None:
        from huddle_cluster_pkg.cluster_scheduler import ClusterScheduler
        _ClusterSchedulerType = ClusterScheduler
    return _ClusterSchedulerType

DEFAULT_MASTER_PORT: int = 7070
DEFAULT_HEARTBEAT_TIMEOUT: float = 30.0
DEFAULT_FLAP_WINDOW: float = 300.0
DEFAULT_FLAP_THRESHOLD: int = 3
DEFAULT_QUARANTINE_RECOVERY: int = 3
_API_V1 = "/v1"
_API_VERSION = "1.0.0"
_VALID_NODE_STATUSES = {"alive", "dead", "quarantined", "leaving"}


from huddle_cluster_pkg.rbac import (  # noqa: F401  (private names re-exported for compatibility)
    _ALL_PERMISSIONS,
    _BUILTIN_ROLES,
    _READ_PERMISSIONS,
    _ROLE_RANK,
    _resolve_api_key_permissions,
    _role_satisfies,
)
from huddle_cluster_pkg.master_ui import (
    build_openapi_spec,
    render_dashboard_html,
    render_swagger_html,
)
from huddle_cluster_pkg.master_http import start_master_http_server


@dataclass
class NodeRecord:
    """One registered agent inside the master's node registry."""

    node_id: str
    address: str
    port: int
    metadata: Dict[str, Any] = field(default_factory=dict)
    status: str = "alive"
    joined_at: float = field(default_factory=time.time)
    last_heartbeat: float = field(default_factory=time.time)
    heartbeat_count: int = 0
    metrics: Dict[str, Any] = field(default_factory=dict)
    death_count: int = 0
    recent_deaths: List[float] = field(default_factory=list)
    consecutive_alive_heartbeats: int = 0
    tls_client_cn: Optional[str] = None

    @property
    def url(self) -> str:
        return f"http://{self.address}:{self.port}"

    @property
    def last_seen_ago(self) -> float:
        return round(time.time() - self.last_heartbeat, 2)

    def to_dict(self) -> Dict[str, Any]:
        d = asdict(self)
        d["url"] = self.url
        d["last_seen_ago_sec"] = self.last_seen_ago
        return d


class MasterNode:
    """Central coordinator for a HuddleCluster deployment."""

    def __init__(
        self,
        host: str = "0.0.0.0",
        port: int = DEFAULT_MASTER_PORT,
        heartbeat_timeout_sec: float = DEFAULT_HEARTBEAT_TIMEOUT,
        flap_window_sec: float = DEFAULT_FLAP_WINDOW,
        flap_threshold: int = DEFAULT_FLAP_THRESHOLD,
        quarantine_recovery_heartbeats: int = DEFAULT_QUARANTINE_RECOVERY,
        purge_after_sec: Optional[float] = None,
        unhealthy_alive_ratio: Optional[float] = None,
        api_keys: Optional[Dict[str, str]] = None,
        tls_certfile: Optional[str] = None,
        tls_keyfile: Optional[str] = None,
        tls_ca_certs: Optional[str] = None,
        tls_require_client_cert: bool = False,
        state_file: Optional[str] = None,
        state_save_interval_sec: float = 5.0,
        scheduler: Optional[Any] = None,
        autoscaler: Optional[Any] = None,
        rolling_updater: Optional[Any] = None,
        service_discovery: Optional[Any] = None,
        ha: Optional[Any] = None,
        multi_region: Optional[Any] = None,
        circuit_breaker: Optional[Any] = None,
        rate_limiter: Optional[Any] = None,
        canary: Optional[Any] = None,
        observability: Optional[Any] = None,
        webhooks: Optional[Any] = None,
        on_node_join: Optional[Callable[[NodeRecord], None]] = None,
        on_node_leave: Optional[Callable[[NodeRecord], None]] = None,
        on_node_dead: Optional[Callable[[NodeRecord], None]] = None,
        on_node_quarantined: Optional[Callable[[NodeRecord], None]] = None,
        on_node_purged: Optional[Callable[[NodeRecord], None]] = None,
        on_cluster_unhealthy: Optional[Callable[[Dict[str, Any]], None]] = None,
        on_cluster_recovered: Optional[Callable[[Dict[str, Any]], None]] = None,
        jwt_secret: Optional[str] = None,
        jwt_users: Optional[Dict[str, Any]] = None,
        jwt_manager: Optional[Any] = None,
        plugins: Optional[List[HuddlePlugin]] = None,
    ) -> None:
        self._host = host
        self._port = port
        self._timeout = heartbeat_timeout_sec
        self._flap_window = flap_window_sec
        self._flap_threshold = flap_threshold
        self._quarantine_recovery = quarantine_recovery_heartbeats
        self._purge_after = purge_after_sec
        if (purge_after_sec is not None
                and purge_after_sec <= heartbeat_timeout_sec):
            logger.warning(
                "purge_after_sec (%.1f) should be greater than "
                "heartbeat_timeout_sec (%.1f), otherwise nodes become "
                "purge-eligible the instant they die, leaving no grace "
                "period for quarantine/recovery",
                purge_after_sec, heartbeat_timeout_sec,
            )

        self._unhealthy_alive_ratio = unhealthy_alive_ratio
        self._cluster_unhealthy = False

        self._api_keys = api_keys
        self._api_key_permissions = _resolve_api_key_permissions(api_keys)
        if jwt_manager is not None:
            self._jwt_manager = jwt_manager
        elif jwt_secret is not None or jwt_users is not None:
            self._jwt_manager = JWTManager(secret_key=jwt_secret)
        else:
            self._jwt_manager = None
        self._jwt_users = jwt_users or {}
        self._plugin_registry = PluginRegistry(master=self)
        if plugins:
            for plug in plugins:
                self._plugin_registry.register(plug)

        if bool(tls_certfile) != bool(tls_keyfile):
            raise ValueError(
                "tls_certfile and tls_keyfile must both be provided together")
        if tls_require_client_cert and not tls_ca_certs:
            raise ValueError(
                "tls_require_client_cert=True requires tls_ca_certs "
                "(the CA used to verify node/client certificates)")
        self._tls_certfile = tls_certfile
        self._tls_keyfile  = tls_keyfile
        self._tls_ca_certs = tls_ca_certs
        self._tls_require_client_cert = tls_require_client_cert
        self._state_file = state_file
        self._state_save_interval = state_save_interval_sec
        self._state_write_lock = threading.Lock()
        self._last_state_save = 0.0

        self._scheduler          = scheduler
        self._autoscaler         = autoscaler
        self._rolling_updater    = rolling_updater
        self._service_discovery  = service_discovery
        self._ha                 = ha
        self._multi_region       = multi_region
        self._circuit_breaker    = circuit_breaker
        self._rate_limiter       = rate_limiter
        self._canary             = canary
        self._observability      = observability
        self._webhooks           = webhooks
        if rolling_updater is not None:
            rolling_updater.attach(self)

        self._nodes: Dict[str, NodeRecord] = {}
        self._lock = threading.RLock()

        self._on_join = on_node_join
        self._on_leave = on_node_leave
        self._on_dead = on_node_dead
        self._on_quarantined = on_node_quarantined
        self._on_purged = on_node_purged
        self._on_cluster_unhealthy = on_cluster_unhealthy
        self._on_cluster_recovered = on_cluster_recovered

        self._http: Optional[http.server.HTTPServer] = None
        self._http_thread: Optional[threading.Thread] = None
        self._monitor_thread: Optional[threading.Thread] = None
        self._running = False
        self._started_at: Optional[float] = None

    
    

    @property
    def port(self) -> int:
        return self._port

    @property
    def host(self) -> str:
        return self._host

    @property
    def is_running(self) -> bool:
        return self._running

    def is_ready(self) -> bool:
        """
        Check if the MasterNode is ready to accept traffic and coordinate nodes.
        In standalone mode, returns True if the master is running.
        In High Availability (HA) mode, delegates to HA readiness (True if leader,
        or follower with a known active leader).
        """
        if not self._running:
            return False
        if self._ha is not None:
            return self._ha.is_ready()
        return True

    @property
    def webhooks(self) -> Optional[Any]:
        return self._webhooks

    def start(self) -> None:
        """Start the master node (non-blocking). Raises if already running."""
        if self._running:
            raise RuntimeError("MasterNode is already running")
        self._running = True
        self._started_at = time.time()
        if (
            self._api_keys is None
            and self._jwt_manager is None
            and self._host not in ("127.0.0.1", "localhost", "::1")
        ):
            logger.warning(
                "MasterNode is listening on %s:%s with NO authentication — anyone "
                "who can reach this port can enroll nodes and control the cluster. "
                "Configure api_keys or jwt_secret (and TLS) for production.",
                self._host, self._port,
            )
        if self._state_file:
            self._load_registry_snapshot()
        self._start_http()
        self._start_monitor()
        if self._autoscaler is not None:
            self._autoscaler.start(self)
        if self._service_discovery is not None:
            self._service_discovery.attach(self)
        if self._ha is not None:
            self_url = f"http://{self._host}:{self._port}"
            self._ha.attach(self, self_url)
        if self._multi_region is not None:
            self._multi_region.attach(self)
        if self._circuit_breaker is not None:
            self._circuit_breaker.attach(self)
        if self._rate_limiter is not None:
            self._rate_limiter.attach(self)
        if self._canary is not None:
            self._canary.attach(self)
        if self._observability is not None:
            self._observability.attach(self)
        if self._webhooks is not None:
            self._webhooks.attach(self)
        logger.info("MasterNode started on %s:%d (timeout=%.0fs)",
                    self._host, self._port, self._timeout)

    def stop(self) -> None:
        """Gracefully shut down the master."""
        if not self._running:
            return
        self._running = False
        if self._autoscaler is not None:
            self._autoscaler.stop()
        if self._service_discovery is not None:
            self._service_discovery.stop()
        if self._ha is not None:
            self._ha.stop()
        if self._multi_region is not None:
            self._multi_region.stop()
        if self._circuit_breaker is not None:
            self._circuit_breaker.stop()
        if self._rate_limiter is not None:
            self._rate_limiter.stop()
        if self._canary is not None:
            self._canary.stop()
        if self._observability is not None:
            self._observability.stop()
        if self._webhooks is not None:
            self._webhooks.stop()
        if self._state_file:
            self._save_registry_snapshot()
        if self._http:
            self._http.shutdown()
        if self._http_thread:
            self._http_thread.join(timeout=1.0)
        if self._monitor_thread:
            self._monitor_thread.join(timeout=1.0)
        logger.info("MasterNode stopped")

    def nodes(self, status: Optional[str] = None) -> List[Dict[str, Any]]:
        """
        Snapshot of all registered nodes, sorted by node_id for stable
        pagination. If `status` is given, it may be a single status or a
        comma-separated list (e.g. "alive,quarantined") to filter by.
        """
        with self._lock:
            records = list(self._nodes.values())

        if status is not None:
            wanted = {s.strip() for s in status.split(",") if s.strip()}
            records = [n for n in records if n.status in wanted]

        records.sort(key=lambda n: n.node_id)
        return [n.to_dict() for n in records]

    def alive_nodes(self) -> List[Dict[str, Any]]:
        """Snapshot of nodes whose status is 'alive' (fully trusted)."""
        with self._lock:
            return [n.to_dict() for n in self._nodes.values()
                    if n.status == "alive"]

    def quarantined_nodes(self) -> List[Dict[str, Any]]:
        """Snapshot of nodes currently quarantined (flapping, not yet fully trusted)."""
        with self._lock:
            return [n.to_dict() for n in self._nodes.values()
                    if n.status == "quarantined"]

    def node_count(self) -> int:
        with self._lock:
            return len(self._nodes)

    
    

    def _save_registry_snapshot(self) -> None:
        """Atomically snapshot the node registry to state_file. No-op if state_file wasn't configured. Best-effort: logs and returns on failure rather than raising, since this runs from a background"""
        if not self._state_file:
            return
        with self._lock:
            payload = {
                "version": 1,
                "saved_at": time.time(),
                "nodes": {nid: asdict(rec) for nid, rec in self._nodes.items()},
            }
        tmp_path = None
        with self._state_write_lock:
            try:
                target_dir = os.path.dirname(os.path.abspath(self._state_file))
                os.makedirs(target_dir, exist_ok=True)
                with tempfile.NamedTemporaryFile(
                    mode="w", suffix=".tmp", dir=target_dir,
                    delete=False, encoding="utf-8",
                ) as fh:
                    tmp_path = fh.name
                    json.dump(payload, fh)
                    fh.flush()
                    os.fsync(fh.fileno())
                os.replace(tmp_path, self._state_file)
                tmp_path = None
                self._last_state_save = time.time()
            except OSError as e:
                logger.error(
                    "MasterNode: failed to save registry snapshot to %s: %s",
                    self._state_file, e,
                )
            finally:
                if tmp_path and os.path.exists(tmp_path):
                    try:
                        os.remove(tmp_path)
                    except OSError:
                        pass

    def _load_registry_snapshot(self) -> None:
        """Restore the node registry from state_file on startup. Restored nodes keep their last-known status and last_heartbeat timestamp — the normal heartbeat-timeout logic in _check_heartbeats() then"""
        try:
            with open(self._state_file, "r", encoding="utf-8") as fh:
                payload = json.load(fh)
        except FileNotFoundError:
            return
        except (json.JSONDecodeError, OSError) as e:
            logger.warning(
                "MasterNode: could not read state_file %s (%s) — "
                "starting with an empty registry", self._state_file, e,
            )
            return

        restored = 0
        with self._lock:
            for node_id, data in payload.get("nodes", {}).items():
                try:
                    self._nodes[node_id] = NodeRecord(**data)
                    restored += 1
                except TypeError as e:
                    logger.warning(
                        "MasterNode: skipping unrecoverable node record "
                        "%r in %s (%s)", node_id, self._state_file, e,
                    )
        logger.info(
            "MasterNode: restored %d node(s) from %s",
            restored, self._state_file,
        )

    def status(self) -> Dict[str, Any]:
        """High-level cluster status suitable for the CLI and dashboards."""
        with self._lock:
            total       = len(self._nodes)
            alive       = sum(1 for n in self._nodes.values() if n.status == "alive")
            dead        = sum(1 for n in self._nodes.values() if n.status == "dead")
            quarantined = sum(1 for n in self._nodes.values() if n.status == "quarantined")
        return {
            "master": f"{self._host}:{self._port}",
            "api_version": _API_VERSION,
            "uptime_sec": round(
                time.time() - (self._started_at or time.time()), 1
            ),
            "total_nodes": total,
            "alive_nodes": alive,
            "dead_nodes":  dead,
            "quarantined_nodes": quarantined,
            "heartbeat_timeout_sec": self._timeout,
            "flap_window_sec": self._flap_window,
            "flap_threshold": self._flap_threshold,
            "quarantine_recovery_heartbeats": self._quarantine_recovery,
            "purge_after_sec": self._purge_after,
            "cluster_unhealthy": self._cluster_unhealthy,
            "unhealthy_alive_ratio": self._unhealthy_alive_ratio,
            "scheduler":         "enabled" if self._scheduler          is not None else "disabled",
            "autoscaler":        "enabled" if self._autoscaler         is not None else "disabled",
            "rolling_updater":   "enabled" if self._rolling_updater    is not None else "disabled",
            "service_discovery": "enabled" if self._service_discovery  is not None else "disabled",
            "ha":                self._ha.status() if self._ha is not None else "disabled",
            "multi_region":      "enabled" if self._multi_region     is not None else "disabled",
            "circuit_breaker":   "enabled" if self._circuit_breaker  is not None else "disabled",
            "rate_limiter":      "enabled" if self._rate_limiter      is not None else "disabled",
            "canary":            self._canary.status() if self._canary is not None else "disabled",
            "observability":     self._observability.summary() if self._observability is not None else "disabled",
            "webhooks":          {"enabled": True, "count": len(self._webhooks.list_subscriptions())} if self._webhooks is not None else "disabled",
        }

    def prometheus_metrics(self) -> str:
        """Prometheus text exposition format for a cluster-wide /v1/metrics endpoint. Aggregates master-level counts plus, for each node, the metrics it last forwarded via heartbeat (e.g. from an attached"""
        with self._lock:
            nodes = list(self._nodes.values())
            total       = len(nodes)
            alive       = sum(1 for n in nodes if n.status == "alive")
            dead        = sum(1 for n in nodes if n.status == "dead")
            quarantined = sum(1 for n in nodes if n.status == "quarantined")
            uptime      = time.time() - (self._started_at or time.time())
            unhealthy   = self._cluster_unhealthy

        lines = [
            "# HELP huddle_master_uptime_seconds Seconds since the master started",
            "# TYPE huddle_master_uptime_seconds gauge",
            f"huddle_master_uptime_seconds {uptime:.1f}",
            "",
            "# HELP huddle_master_total_nodes Total nodes ever registered (any status)",
            "# TYPE huddle_master_total_nodes gauge",
            f"huddle_master_total_nodes {total}",
            "",
            "# HELP huddle_master_alive_nodes Nodes currently fully trusted",
            "# TYPE huddle_master_alive_nodes gauge",
            f"huddle_master_alive_nodes {alive}",
            "",
            "# HELP huddle_master_dead_nodes Nodes that missed their heartbeat deadline",
            "# TYPE huddle_master_dead_nodes gauge",
            f"huddle_master_dead_nodes {dead}",
            "",
            "# HELP huddle_master_quarantined_nodes Nodes flapping, not yet fully trusted",
            "# TYPE huddle_master_quarantined_nodes gauge",
            f"huddle_master_quarantined_nodes {quarantined}",
            "",
            "# HELP huddle_master_unhealthy 1 if alive-node ratio is below threshold, else 0",
            "# TYPE huddle_master_unhealthy gauge",
            f"huddle_master_unhealthy {1 if unhealthy else 0}",
        ]


        lines += [
            "",
            "# HELP huddle_node_up Node status as a number: 1=alive, 0.5=quarantined, 0=dead",
            "# TYPE huddle_node_up gauge",
        ]
        status_value = {"alive": 1, "quarantined": 0.5, "dead": 0, "leaving": 0}
        for n in nodes:
            lines.append(
                f'huddle_node_up{{node_id="{n.node_id}"}} '
                f"{status_value.get(n.status, 0)}"
            )

        lines += [
            "",
            "# HELP huddle_node_heartbeat_count Total heartbeats received from this node",
            "# TYPE huddle_node_heartbeat_count counter",
        ]
        for n in nodes:
            lines.append(f'huddle_node_heartbeat_count{{node_id="{n.node_id}"}} {n.heartbeat_count}')

        lines += [
            "",
            "# HELP huddle_node_death_count Total times this node has been marked dead",
            "# TYPE huddle_node_death_count counter",
        ]
        for n in nodes:
            lines.append(f'huddle_node_death_count{{node_id="{n.node_id}"}} {n.death_count}')

        lines += [
            "",
            "# HELP huddle_node_last_seen_seconds Seconds since the last heartbeat",
            "# TYPE huddle_node_last_seen_seconds gauge",
        ]
        for n in nodes:
            lines.append(
                f'huddle_node_last_seen_seconds{{node_id="{n.node_id}"}} {n.last_seen_ago:.1f}'
            )


        forwarded = {
            "fairness_score":   ("huddle_node_fairness_score",
                                 "Per-node load-balancing fairness score (0-1)", "gauge"),
            "inner_servers":    ("huddle_node_inner_servers",
                                 "Backend servers currently in the inner (active) ring", "gauge"),
            "outer_servers":    ("huddle_node_outer_servers",
                                 "Backend servers currently in the outer (cooled-down) ring", "gauge"),
            "rotation_count":   ("huddle_node_rotation_count",
                                 "Total inner/outer ring rotations on this node", "counter"),
            "requests_per_sec": ("huddle_node_requests_per_sec",
                                 "Current request rate reported by this node", "gauge"),
        }
        for metric_key, (metric_name, help_text, mtype) in forwarded.items():
            # Only numeric agent-reported values are exported: a string value
            # would otherwise be able to inject extra lines into the exposition.
            node_values = [
                (n.node_id, n.metrics[metric_key]) for n in nodes
                if isinstance(n.metrics, dict)
                and isinstance(n.metrics.get(metric_key), (int, float))
                and not isinstance(n.metrics.get(metric_key), bool)
            ]
            if not node_values:
                continue
            lines += [
                "",
                f"# HELP {metric_name} {help_text}",
                f"# TYPE {metric_name} {mtype}",
            ]
            for node_id, value in node_values:
                lines.append(f'{metric_name}{{node_id="{node_id}"}} {value}')

        return "\n".join(lines) + "\n"

    def dashboard_html(self) -> str:
        return render_dashboard_html()

    def register_plugin(self, plugin: HuddlePlugin) -> None:
        self._plugin_registry.register(plugin)

    def unregister_plugin(self, name: str) -> bool:
        return self._plugin_registry.unregister(name)

    def list_plugins(self) -> List[str]:
        return self._plugin_registry.list_plugins()

    def openapi_spec(self) -> Dict[str, Any]:
        return build_openapi_spec(self._host, self._port)

    def swagger_html(self) -> str:
        return render_swagger_html()

    def _start_http(self) -> None:
        start_master_http_server(self)

    def _start_monitor(self) -> None:
        self._monitor_thread = threading.Thread(
            target=self._monitor_loop,
            name="master-monitor",
            daemon=True,
        )
        self._monitor_thread.start()

    def _monitor_loop(self) -> None:
        check_every = max(0.05, self._timeout / 5)
        while self._running:
            time.sleep(check_every)
            if self._running:
                self._check_heartbeats()
                self._check_cluster_health()
                if (self._state_file
                        and time.time() - self._last_state_save
                        >= self._state_save_interval):
                    self._save_registry_snapshot()

    def _check_heartbeats(self) -> None:
        now = time.time()
        newly_dead: List[NodeRecord] = []
        purged: List[NodeRecord] = []

        with self._lock:
            for node in list(self._nodes.values()):
                timed_out = (now - node.last_heartbeat) > self._timeout

                if node.status in ("alive", "quarantined") and timed_out:
                    node.status = "dead"
                    self._record_death(node, now)
                    newly_dead.append(node)

                elif (node.status == "dead"
                      and self._purge_after is not None
                      and (now - node.last_heartbeat) > self._purge_after):
                    purged.append(node)

            for node in purged:
                self._nodes.pop(node.node_id, None)

        for node in newly_dead:
            logger.warning(
                "Node '%s' heartbeat timed out (%.0fs) — marked dead",
                node.node_id, node.last_seen_ago,
            )
            if self._on_dead:
                try:
                    self._on_dead(node)
                except Exception:
                    logger.exception("on_node_dead callback raised")
            self._plugin_registry.dispatch_node_dead(node)

        for node in purged:
            logger.info(
                "Node '%s' purged from registry (dead longer than %.0fs)",
                node.node_id, self._purge_after,
            )
            if self._on_purged:
                try:
                    self._on_purged(node)
                except Exception:
                    logger.exception("on_node_purged callback raised")

    def _record_death(self, node: NodeRecord, now: float) -> None:
        """
        Record a death event on the node for flap-window tracking.
        Caller must hold self._lock.
        """
        node.death_count += 1
        node.recent_deaths.append(now)
        cutoff = now - self._flap_window
        node.recent_deaths = [t for t in node.recent_deaths if t >= cutoff]
        node.consecutive_alive_heartbeats = 0

    def _check_cluster_health(self) -> None:
        """
        Fire on_cluster_unhealthy / on_cluster_recovered based on the
        fraction of nodes currently alive, if unhealthy_alive_ratio is set.
        An empty cluster (no nodes registered yet) is never considered
        unhealthy — there's nothing to be unhealthy about.
        """
        if self._unhealthy_alive_ratio is None:
            return

        with self._lock:
            total = len(self._nodes)
            if total == 0:
                return
            alive = sum(1 for n in self._nodes.values() if n.status == "alive")

        ratio = alive / total
        is_unhealthy = ratio < self._unhealthy_alive_ratio

        fire_unhealthy = False
        fire_recovered = False
        if is_unhealthy and not self._cluster_unhealthy:
            self._cluster_unhealthy = True
            fire_unhealthy = True
        elif not is_unhealthy and self._cluster_unhealthy:
            self._cluster_unhealthy = False
            fire_recovered = True

        if not (fire_unhealthy or fire_recovered):
            return

        snapshot = {
            "total_nodes": total,
            "alive_nodes": alive,
            "alive_ratio": round(ratio, 3),
            "threshold": self._unhealthy_alive_ratio,
        }

        if fire_unhealthy:
            logger.warning(
                "Cluster health degraded: %.0f%% alive (%d/%d) — below "
                "threshold %.0f%%",
                ratio * 100, alive, total, self._unhealthy_alive_ratio * 100,
            )
            if self._on_cluster_unhealthy:
                try:
                    self._on_cluster_unhealthy(snapshot)
                except Exception:
                    logger.exception("on_cluster_unhealthy callback raised")

        if fire_recovered:
            logger.info(
                "Cluster health recovered: %.0f%% alive (%d/%d)",
                ratio * 100, alive, total,
            )
            if self._on_cluster_recovered:
                try:
                    self._on_cluster_recovered(snapshot)
                except Exception:
                    logger.exception("on_cluster_recovered callback raised")


    

    def _handle_join(self, data: Dict, tls_client_cn: Optional[str] = None) -> Dict:
        raw_id   = data.get("node_id")
        raw_addr = data.get("address")
        port     = data.get("port")

        if not isinstance(raw_id, str) or not raw_id.strip():
            return {"ok": False, "error": "node_id is required"}
        if not isinstance(raw_addr, str) or not raw_addr.strip():
            return {"ok": False, "error": "address is required"}
        node_id = raw_id.strip()
        address = raw_addr.strip()
        if not _NODE_ID_RE.match(node_id):
            return {"ok": False, "error": (
                "node_id must be 1-128 chars of letters, digits, '.', '_', ':' or '-' "
                "and start with a letter or digit")}
        if not _valid_address(address):
            return {"ok": False, "error": "address must be an IP address or a valid hostname"}
        if isinstance(port, bool) or not isinstance(port, int) or port < 1 or port > 65535:
            return {"ok": False, "error": "valid integer port (1-65535) is required"}
        metadata = data.get("metadata") or {}
        if not isinstance(metadata, dict):
            return {"ok": False, "error": "metadata must be a JSON object"}
        try:
            if len(json.dumps(metadata, default=str)) > _MAX_METADATA_BYTES:
                return {"ok": False, "error": f"metadata exceeds {_MAX_METADATA_BYTES} bytes"}
        except (TypeError, ValueError):
            return {"ok": False, "error": "metadata is not serialisable"}

        fire_quarantined = False
        quarantined_node: Optional[NodeRecord] = None
        new_record: Optional[NodeRecord] = None

        with self._lock:
            existing = self._nodes.get(node_id)
            if existing:
                # A node_id bound to a client certificate cannot be taken over
                # (address/port hijack) by a different identity.
                if existing.tls_client_cn and tls_client_cn != existing.tls_client_cn:
                    logger.warning(
                        "Rejected re-join of node '%s': client certificate CN mismatch",
                        node_id,
                    )
                    return {
                        "ok": False,
                        "code": "identity_mismatch",
                        "error": "node_id is bound to a different client certificate",
                    }
                if existing.status == "alive" and (existing.address, existing.port) != (address, port):
                    logger.warning(
                        "Alive node '%s' re-joined with a new endpoint %s:%d (was %s:%d)",
                        node_id, address, port, existing.address, existing.port,
                    )
                existing.address        = address
                existing.port           = port
                existing.metadata       = metadata
                if tls_client_cn:
                    existing.tls_client_cn = tls_client_cn
                now = time.time()
                existing.last_heartbeat = now

                if existing.status == "dead":
                    cutoff = now - self._flap_window
                    existing.recent_deaths = [
                        t for t in existing.recent_deaths if t >= cutoff
                    ]
                    if len(existing.recent_deaths) >= self._flap_threshold:
                        existing.status = "quarantined"
                        existing.consecutive_alive_heartbeats = 1
                        fire_quarantined  = True
                        quarantined_node  = existing
                    else:
                        existing.status = "alive"
                elif existing.status == "leaving":
                    existing.status = "alive"

                action = "re-joined"
            else:
                new_record = NodeRecord(
                    node_id  = node_id,
                    address  = address,
                    port     = port,
                    metadata = metadata,
                    tls_client_cn = tls_client_cn,
                )
                self._nodes[node_id] = new_record
                action = "joined"

        if fire_quarantined:
            logger.warning(
                "Node '%s' is flapping (rejoined with >= %d deaths in last "
                "%.0fs) — quarantined",
                node_id, self._flap_threshold, self._flap_window,
            )
            if self._on_quarantined:
                try:
                    self._on_quarantined(quarantined_node)
                except Exception:
                    logger.exception("on_node_quarantined callback raised")

        if action == "joined":
            logger.info("Node '%s' joined from %s:%d", node_id, address, port)
            if self._on_join:
                try:
                    self._on_join(new_record)
                except Exception:
                    logger.exception("on_node_join callback raised")
            self._plugin_registry.dispatch_node_join(new_record)
        else:
            logger.info("Node '%s' re-joined from %s:%d", node_id, address, port)

        return {
            "ok": True,
            "action": action,
            "node_id": node_id,
            "heartbeat_timeout_sec": self._timeout,
        }

    def _handle_heartbeat(self, node_id: str, data: Dict) -> Dict:
        fire_quarantined = False
        quarantined_node: Optional[NodeRecord] = None

        with self._lock:
            node = self._nodes.get(node_id)
            if not node:
                return {"ok": False, "error": f"unknown node '{node_id}'"}

            now = time.time()
            node.last_heartbeat  = now
            node.heartbeat_count += 1
            node.metrics         = _sanitize_metrics(data.get("metrics"))

            if node.status == "dead":
                cutoff = now - self._flap_window
                node.recent_deaths = [t for t in node.recent_deaths if t >= cutoff]
                if len(node.recent_deaths) >= self._flap_threshold:
                    node.status = "quarantined"
                    node.consecutive_alive_heartbeats = 1
                    fire_quarantined = True
                    quarantined_node = node
                else:
                    node.status = "alive"
                    logger.info("Node '%s' recovered (heartbeat received)", node_id)

            elif node.status == "quarantined":
                node.consecutive_alive_heartbeats += 1
                if node.consecutive_alive_heartbeats >= self._quarantine_recovery:
                    node.status = "alive"
                    node.recent_deaths = []
                    logger.info(
                        "Node '%s' promoted out of quarantine after %d "
                        "consecutive heartbeats",
                        node_id, node.consecutive_alive_heartbeats,
                    )

            heartbeat_count = node.heartbeat_count

        if fire_quarantined:
            logger.warning(
                "Node '%s' is flapping (>= %d deaths in last %.0fs) — "
                "quarantined, needs %d consecutive heartbeats to recover full trust",
                node_id, self._flap_threshold, self._flap_window,
                self._quarantine_recovery,
            )
            if self._on_quarantined:
                try:
                    self._on_quarantined(quarantined_node)
                except Exception:
                    logger.exception("on_node_quarantined callback raised")

        self._plugin_registry.dispatch_node_heartbeat(node_id, data.get("metrics"))
        return {"ok": True, "node_id": node_id, "heartbeat": heartbeat_count}

    def _handle_leave(self, node_id: str) -> Dict:
        with self._lock:
            node = self._nodes.get(node_id)
            if not node:
                return {"ok": False, "error": f"unknown node '{node_id}'"}
            node.status = "leaving"

        logger.info("Node '%s' is leaving the cluster", node_id)
        if self._on_leave:
            try:
                self._on_leave(node)
            except Exception:
                logger.exception("on_node_leave callback raised")
        self._plugin_registry.dispatch_node_leave(node)

        with self._lock:
            self._nodes.pop(node_id, None)

        return {"ok": True, "node_id": node_id, "action": "left"}

    
    

    def __repr__(self) -> str:
        return (
            f"MasterNode(host={self._host!r}, port={self._port}, "
            f"nodes={len(self._nodes)}, running={self._running})"
        )