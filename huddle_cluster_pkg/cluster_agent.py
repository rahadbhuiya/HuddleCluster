"""
Per-node agent that registers with MasterNode, sends heartbeats, and reports metrics.
"""

from __future__ import annotations

import json
import logging
import socket
import ssl
import threading
import time
import urllib.error
import urllib.request
from typing import Any, Callable, Dict, Optional

logger = logging.getLogger(__name__)

DEFAULT_HEARTBEAT_INTERVAL: float = 10.0
DEFAULT_JOIN_RETRY: int = 5
DEFAULT_JOIN_BACKOFF: float = 2.0
DEFAULT_REQUEST_TIMEOUT: float = 3.0
_API_V1 = "/v1"


class AgentNode:
    """Registers with a MasterNode and sends periodic heartbeats."""

    def __init__(
        self,
        node_id: str,
        master_url: str,
        port: int,
        cluster: Any = None,
        address: Optional[str] = None,
        heartbeat_interval_sec: float = DEFAULT_HEARTBEAT_INTERVAL,
        request_timeout_sec: float = DEFAULT_REQUEST_TIMEOUT,
        metadata: Optional[Dict[str, Any]] = None,
        api_key: Optional[str] = None,
        tls_verify: bool = True,
        tls_ca_certs: Optional[str] = None,
        tls_client_cert: Optional[str] = None,
        tls_client_key: Optional[str] = None,
        on_master_unreachable: Optional[Callable[[], None]] = None,
        on_recovered: Optional[Callable[[], None]] = None,
    ) -> None:
        if not node_id or not node_id.strip():
            raise ValueError("node_id must be a non-empty string")
        if not master_url:
            raise ValueError("master_url is required")
        if port < 1 or port > 65535:
            raise ValueError(f"port must be in range 1-65535, got {port}")

        self._node_id  = node_id.strip()
        self._master   = master_url.rstrip("/")
        self._port     = port
        self._cluster  = cluster
        self._address  = (address or "").strip() or self._detect_address()
        self._interval = heartbeat_interval_sec
        self._request_timeout = request_timeout_sec
        self._metadata = metadata or {}
        self._api_key  = api_key
        self._ssl_context = self._build_ssl_context(
            tls_verify, tls_ca_certs, tls_client_cert, tls_client_key)
        self._on_unreachable = on_master_unreachable
        self._on_recovered   = on_recovered

        self._running               = False
        self._joined                = False
        self._hb_count              = 0
        self._last_hb_ok: Optional[float] = None
        self._consecutive_failures  = 0
        self._hb_thread: Optional[threading.Thread] = None
        self._stop_event = threading.Event()
        self._lock = threading.Lock()

    
    

    @property
    def node_id(self) -> str:
        return self._node_id

    @property
    def joined(self) -> bool:
        return self._joined

    @property
    def heartbeat_count(self) -> int:
        return self._hb_count

    @property
    def address(self) -> str:
        return self._address

    
    

    def start(self, retry: int = DEFAULT_JOIN_RETRY) -> None:
        """Start the agent. Returns immediately (does not block)."""
        if self._running:
            raise RuntimeError("AgentNode is already running")
        self._running = True
        self._stop_event.clear()
        self._hb_thread = threading.Thread(
            target=self._run,
            args=(retry,),
            name=f"agent-{self._node_id}",
            daemon=True,
        )
        self._hb_thread.start()
        logger.info(
            "AgentNode '%s' starting (master=%s, address=%s:%d)",
            self._node_id, self._master, self._address, self._port,
        )

    def _run(self, retry: int) -> None:
        """Background thread entry point: join (with retry), then heartbeat forever."""
        self._join_with_retry(retry)
        self._heartbeat_loop()

    def stop(self) -> None:
        """Send a leave request and stop the heartbeat thread."""
        if not self._running:
            return
        self._running = False
        self._stop_event.set()
        if self._joined:
            self._send_leave()
        if self._hb_thread:
            self._hb_thread.join(timeout=2.0)
        logger.info("AgentNode '%s' stopped", self._node_id)

    def status(self) -> Dict[str, Any]:
        """Return the current agent state as a dict."""
        return {
            "node_id":              self._node_id,
            "address":              self._address,
            "port":                 self._port,
            "master_url":           self._master,
            "joined":               self._joined,
            "running":              self._running,
            "heartbeat_count":      self._hb_count,
            "last_heartbeat_ok":    self._last_hb_ok,
            "interval_sec":         self._interval,
            "request_timeout_sec":  self._request_timeout,
            "consecutive_failures": self._consecutive_failures,
            "metadata":             self._metadata,
        }

    
    

    @staticmethod
    def _build_ssl_context(
        tls_verify: bool,
        tls_ca_certs: Optional[str],
        tls_client_cert: Optional[str],
        tls_client_key: Optional[str],
    ) -> Optional[ssl.SSLContext]:
        """Build an SSLContext for connecting to an HTTPS master. Returns None for the all-defaults case (verify against the system trust store, no client cert) - urllib does that itself without a"""
        if tls_verify and not tls_ca_certs and not tls_client_cert:
            return None

        ctx = ssl.create_default_context(cafile=tls_ca_certs)
        if not tls_verify:
            ctx.check_hostname = False
            ctx.verify_mode = ssl.CERT_NONE
        if tls_client_cert:
            ctx.load_cert_chain(
                certfile=tls_client_cert, keyfile=tls_client_key)
        return ctx

    def _urlopen(self, req: urllib.request.Request, timeout: float):
        if self._ssl_context is not None:
            return urllib.request.urlopen(req, timeout=timeout, context=self._ssl_context)
        return urllib.request.urlopen(req, timeout=timeout)

    
    

    def _join_with_retry(self, max_retry: int) -> None:
        for attempt in range(1, max_retry + 1):
            if self._send_join():
                self._joined = True
                return
            if attempt < max_retry:
                wait = DEFAULT_JOIN_BACKOFF * attempt
                logger.warning(
                    "Join attempt %d/%d failed — retrying in %.1fs",
                    attempt, max_retry, wait,
                )
                if self._stop_event.wait(timeout=wait):
                    return
        logger.error(
            "AgentNode '%s' failed to join master after %d attempts",
            self._node_id, max_retry,
        )

    def _send_join(self) -> bool:
        payload = {
            "node_id":  self._node_id,
            "address":  self._address,
            "port":     self._port,
            "metadata": self._metadata,
        }
        resp = self._post(f"{_API_V1}/nodes/join", payload)
        if resp and resp.get("ok"):
            action = resp.get("action", "joined")
            logger.info(
                "AgentNode '%s' %s master (%s)",
                self._node_id, action, self._master,
            )
            return True
        logger.warning("Join rejected by master: %s", resp)
        return False

    
    

    def _heartbeat_loop(self) -> None:
        while self._running:
            if self._stop_event.wait(timeout=self._interval):
                break
            if not self._running:
                break
            self._send_heartbeat()

    def _send_heartbeat(self) -> bool:
        """Send one heartbeat to the master."""
        metrics: Dict[str, Any] = {}
        if self._cluster is not None:
            try:
                report = self._cluster.health_report()
                metrics = {
                    "inner_servers":    report.get("inner_count", 0),
                    "outer_servers":    report.get("outer_count", 0),
                    "fairness_score":   report.get("fairness_score", 0.0),
                    "rotation_count":   report.get("rotation_count", 0),
                    "requests_per_sec": report.get("requests_per_sec", 0.0),
                }
            except Exception:
                logger.debug("Could not collect cluster metrics", exc_info=True)

        url  = f"{_API_V1}/nodes/{self._node_id}/heartbeat"
        resp = self._post(url, {"metrics": metrics})
        ok              = bool(resp and resp.get("ok"))
        master_reachable = resp is not None

        fire_unreachable = False
        fire_recovered   = False
        should_rejoin    = False

        with self._lock:
            if ok:
                prev_failures            = self._consecutive_failures
                self._hb_count          += 1
                self._last_hb_ok         = time.time()
                self._consecutive_failures = 0
                if prev_failures > 0:
                    fire_recovered = True
            else:
                self._consecutive_failures += 1
                logger.warning(
                    "Heartbeat #%d failed for node '%s' (consecutive=%d)",
                    self._hb_count + 1,
                    self._node_id,
                    self._consecutive_failures,
                )
                if self._consecutive_failures == 1:
                    fire_unreachable = True
                if master_reachable and self._consecutive_failures % 3 == 0:
                    should_rejoin = True


        if should_rejoin:
            if self._send_join():
                self._joined = True

        if fire_recovered:
            logger.info("AgentNode '%s' reconnected to master", self._node_id)
            if self._on_recovered:
                try:
                    self._on_recovered()
                except Exception:
                    logger.exception("on_recovered callback raised")
            if not should_rejoin:
                self._send_join()

        if fire_unreachable and self._on_unreachable:
            try:
                self._on_unreachable()
            except Exception:
                logger.exception("on_master_unreachable callback raised")

        return ok

    
    

    def _send_leave(self) -> None:
        url = f"{self._master}{_API_V1}/nodes/{self._node_id}"
        req = urllib.request.Request(url, method="DELETE")
        req.add_header("Content-Type", "application/json")
        if self._api_key:
            req.add_header("Authorization", f"Bearer {self._api_key}")
        try:
            with self._urlopen(req, self._request_timeout):
                pass
            logger.info("AgentNode '%s' deregistered from master", self._node_id)
        except Exception as exc:
            logger.warning("Leave request failed (master may be down): %s", exc)

    
    

    def _post(self, path: str, payload: Dict) -> Optional[Dict]:
        """POST JSON to master.  Returns: - The parsed JSON body on any HTTP response (200 or 4xx/5xx)."""
        url  = f"{self._master}{path}"
        data = json.dumps(payload).encode()
        req  = urllib.request.Request(url, data=data, method="POST")
        req.add_header("Content-Type",   "application/json")
        req.add_header("Content-Length", str(len(data)))
        if self._api_key:
            req.add_header("Authorization", f"Bearer {self._api_key}")
        try:
            with self._urlopen(req, self._request_timeout) as resp:
                return json.loads(resp.read())
        except urllib.error.HTTPError as exc:
            try:
                return json.loads(exc.read())
            except Exception:
                return {"ok": False, "error": str(exc)}
        except urllib.error.URLError as exc:
            reason = getattr(exc, "reason", exc)
            if isinstance(reason, ssl.SSLCertVerificationError) or "CERTIFICATE_VERIFY_FAILED" in str(exc):
                logger.warning(
                    "POST %s failed: TLS certificate verification failed (%s). "
                    "If the master is using a self-signed certificate, pass "
                    "tls_ca_certs=<path to the master's cert/CA> (preferred) "
                    "or tls_verify=False (dev/testing only — this disables "
                    "protection against man-in-the-middle attacks) when "
                    "constructing AgentNode.",
                    url, reason,
                )
            else:
                logger.debug("POST %s failed (master unreachable): %s", url, exc)
            return None
        except Exception as exc:
            logger.debug("POST %s unexpected error: %s", url, exc)
            return None

    
    

    @staticmethod
    def _detect_address() -> str:
        """Best-effort non-loopback local IP address."""
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            s.settimeout(0.1)
            s.connect(("8.8.8.8", 80))
            addr = s.getsockname()[0]
            s.close()
            return addr
        except Exception:
            return "127.0.0.1"

    def __repr__(self) -> str:
        return (
            f"AgentNode(id={self._node_id!r}, "
            f"master={self._master!r}, "
            f"joined={self._joined}, "
            f"hb={self._hb_count})"
        )