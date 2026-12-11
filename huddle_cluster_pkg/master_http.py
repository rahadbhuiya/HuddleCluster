"""HTTP server and REST API request handler for MasterNode."""

from __future__ import annotations

import hmac
import http.server
import json
import logging
import re
import ssl
import threading
import time
import urllib.parse
from typing import Any, Dict, Optional

from huddle_cluster_pkg.auth import JWTAuthError, JWTExpiredError

logger = logging.getLogger("huddle_cluster_pkg.cluster_master")

_API_V1 = "/v1"

# Hard cap for request bodies (override with MasterNode._max_body_bytes).
_MAX_BODY_BYTES = 1024 * 1024


class _PayloadTooLarge(Exception):
    """Raised while reading a request body that exceeds the size cap."""
_VALID_NODE_STATUSES = {"alive", "dead", "quarantined", "leaving"}


def start_master_http_server(master: Any) -> None:
    """Create, optionally wrap with TLS, and start the MasterNode HTTP server."""

    # --- brute-force throttle for /auth/token (per IP+user and per IP) ---
    _fail_lock = threading.Lock()
    _fails: Dict[str, Any] = {}
    _FAIL_WINDOW_S, _FAIL_MAX_USER, _FAIL_MAX_IP, _FAIL_TABLE_MAX = 60.0, 5, 20, 10_000

    def _fail_keys(ip: str, user: str):
        return (f"u:{ip}:{user}", f"ip:{ip}")

    def _login_blocked(ip: str, user: str) -> bool:
        now = time.monotonic()
        with _fail_lock:
            for key, limit in zip(_fail_keys(ip, user), (_FAIL_MAX_USER, _FAIL_MAX_IP)):
                rec = _fails.get(key)
                if rec and now - rec[1] < _FAIL_WINDOW_S and rec[0] >= limit:
                    return True
        return False

    def _login_failed(ip: str, user: str) -> None:
        now = time.monotonic()
        with _fail_lock:
            if len(_fails) >= _FAIL_TABLE_MAX:
                for k in [k for k, v in _fails.items() if now - v[1] >= _FAIL_WINDOW_S]:
                    del _fails[k]
                if len(_fails) >= _FAIL_TABLE_MAX:
                    _fails.clear()
            for key in _fail_keys(ip, user):
                cnt, start = _fails.get(key, (0, now))
                if now - start >= _FAIL_WINDOW_S:
                    cnt, start = 0, now
                _fails[key] = (cnt + 1, start)

    def _login_ok(ip: str, user: str) -> None:
        with _fail_lock:
            _fails.pop(_fail_keys(ip, user)[0], None)

    class _Handler(http.server.BaseHTTPRequestHandler):
        timeout = 30   # drop slow/idle clients (slowloris)
        def log_message(self, fmt, *args):   # type: ignore[override]
            logger.debug("HTTP %s", fmt % args)


        def _check_leader(self) -> bool:
            """
            If HA is enabled and this node is in read-only partition mode,
            reject with 503 to prevent split-brain writes. If this node is
            not the leader, send a 307 redirect with X-Leader-URL and return
            False so the caller can short-circuit. Returns True if OK to proceed.
            """
            if master._ha is None:
                return True
            if master._ha.is_readonly():
                body = json.dumps({
                    "ok": False,
                    "error": "cluster partition detected — master is in read-only mode to prevent split-brain",
                    "split_brain": True,
                    "partition_state": master._ha.partition_state(),
                }).encode()
                self.send_response(503)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return False
            if master._ha.is_leader():
                return True
            leader_url = master._ha.leader_url()
            body = json.dumps({
                "ok": False,
                "error": "not the leader — retry against the leader",
                "leader_url": leader_url,
            }).encode()
            self.send_response(307)
            if leader_url:
                self.send_header("Location", leader_url + self.path)
                self.send_header("X-Leader-URL", leader_url)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return False

        def _trace_response(self, code: int) -> None:
            """Echo the request's trace ID and buffer an http_request event."""
            if master._observability is None:
                return
            trace_id = getattr(self, "_trace_id", None)
            if trace_id:
                self.send_header("X-Trace-Id", trace_id)
            master._observability.record_event(
                "http_request", trace_id=trace_id,
                method=self.command, path=self.path.split("?")[0], status=code,
            )

        def _send_json(self, code: int, body: Any) -> None:
            data = json.dumps(body, indent=2).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self._trace_response(code)
            self.end_headers()
            self.wfile.write(data)

        def _send_text(self, code: int, body: str, content_type: str) -> None:
            data = body.encode()
            self.send_response(code)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(data)))
            self._trace_response(code)
            self.end_headers()
            self.wfile.write(data)

        def _read_json(self) -> Optional[Dict]:
            """
            Parse the JSON object body. Returns None for malformed input
            (callers answer 400); raises _PayloadTooLarge for oversized bodies
            (answered 413 by do_POST).
            """
            try:
                length = int(self.headers.get("Content-Length", "0"))
            except (TypeError, ValueError):
                return None
            if length < 0:
                return None
            if length == 0:
                return {}
            if length > getattr(master, "_max_body_bytes", _MAX_BODY_BYTES):
                raise _PayloadTooLarge()
            try:
                data = json.loads(self.rfile.read(length))
            except (json.JSONDecodeError, ValueError):   # incl. UnicodeDecodeError
                return None
            return data if isinstance(data, dict) else None

        def _check_auth(self, required_permission: str) -> bool:
            """
            Returns True if the request is authorized to proceed.
            Supports both cryptographic JWT tokens and static API keys.
            """
            if master._api_keys is None and master._jwt_manager is None:
                return True

            header = self.headers.get("Authorization", "")
            if not header.startswith("Bearer "):
                self._send_json(401, {
                    "ok": False,
                    "error": "missing Authorization header (expected 'Bearer <token>')"
                })
                return False

            token = header[len("Bearer "):].strip()

            if master._jwt_manager is not None:
                try:
                    claims = master._jwt_manager.decode_and_verify(token, expected_type="access")
                    if not claims.has_permission(required_permission):
                        logger.warning(
                            "Rejected JWT request: '%s' lacks '%s' permission",
                            claims.sub, required_permission,
                        )
                        self._send_json(403, {
                            "ok": False,
                            "error": f"token lacks required '{required_permission}' permission"
                        })
                        return False
                    self._claims = claims
                    return True
                except JWTExpiredError:
                    self._send_json(401, {"ok": False, "error": "token expired", "code": "token_expired"})
                    return False
                except JWTAuthError:
                    pass

            if master._api_key_permissions is not None:
                scopes = None
                tok = token.encode("utf-8", "replace")
                for known_key, known_scopes in master._api_key_permissions.items():
                    # constant-time compare; no early exit so timing leaks nothing
                    if hmac.compare_digest(known_key.encode("utf-8", "replace"), tok):
                        scopes = known_scopes
                if scopes is not None:
                    if required_permission not in scopes:
                        logger.warning(
                            "Rejected request: key lacks '%s' permission",
                            required_permission,
                        )
                        self._send_json(403, {
                            "ok": False,
                            "error": f"this API key lacks required '{required_permission}' permission"
                        })
                        return False
                    return True

            logger.warning("Rejected request: invalid API key or token")
            self._send_json(401, {"ok": False, "error": "invalid API key or token"})
            return False

        def _tls_client_cn(self) -> Optional[str]:
            """Common Name from the client's TLS certificate, if this connection is over TLS with a client cert presented and verified (tls_ca_certs configured on the master). Returns"""
            sslobj = getattr(self.connection, "_sslobj", None)
            if sslobj is None:
                return None
            try:
                cert = self.connection.getpeercert()
            except Exception:
                return None
            if not cert:
                return None
            for rdn in cert.get("subject", ()):
                for key, value in rdn:
                    if key == "commonName":
                        return value
            return None


        def do_GET(self) -> None:
            path = self.path.split("?")[0]
            if master._observability is not None:
                self._trace_id = master._observability.start_trace(
                    self.headers.get("X-Trace-Id"))

            if path == "/dashboard":
                self._send_text(200, master.dashboard_html(),
                                 "text/html; charset=utf-8")

            elif path in ("/healthz", "/livez", f"{_API_V1}/healthz", f"{_API_V1}/livez"):
                self._send_json(200, {"status": "ok"})

            elif path in ("/readyz", f"{_API_V1}/readyz"):
                if master.is_ready():
                    self._send_json(200, {"status": "ready"})
                else:
                    self._send_json(503, {"status": "not_ready", "error": "master is not ready"})

            elif path == f"{_API_V1}/health":
                self._send_json(200, {"status": "ok"})

            elif path == f"{_API_V1}/openapi.json":
                self._send_json(200, master.openapi_spec())

            elif path == f"{_API_V1}/auth/me":
                if not self._check_auth("status:read"):
                    return
                claims = getattr(self, "_claims", None)
                if claims:
                    self._send_json(200, claims.to_dict())
                else:
                    self._send_json(200, {"sub": "api-key-user", "auth_method": "static_key"})
                return

            elif path == f"{_API_V1}/plugins":
                if not self._check_auth("status:read"):
                    return
                self._send_json(200, {"plugins": master.list_plugins()})
                return

            elif path == f"{_API_V1}/ha/status":
                if not self._check_auth("status:read"):
                    return
                if master._ha is None:
                    self._send_json(503, {
                        "ok": False,
                        "error": "HA is not enabled on this master",
                    })
                    return
                self._send_json(200, master._ha.status())

            elif path == f"{_API_V1}/docs":
                self._send_text(200, master.swagger_html(),
                                 "text/html; charset=utf-8")

            elif path == f"{_API_V1}/status":
                if not self._check_auth("status:read"):
                    return
                self._send_json(200, master.status())

            elif path == f"{_API_V1}/scheduler/next":
                if not self._check_auth("scheduler:read"):
                    return
                if master._scheduler is None:
                    self._send_json(503, {
                        "ok": False,
                        "error": "scheduler is not enabled on this master",
                    })
                    return
                qs = urllib.parse.parse_qs(
                    urllib.parse.urlsplit(self.path).query
                )
                affinity = qs.get("affinity", [None])[0]
                node = master._scheduler.pick(master.nodes(), affinity_key=affinity)
                if node is None:
                    self._send_json(503, {
                        "ok": False,
                        "error": "no eligible node available",
                    })
                else:
                    self._send_json(200, {"ok": True, "node": node})

            elif path == f"{_API_V1}/scheduler/stats":
                if not self._check_auth("scheduler:read"):
                    return
                if master._scheduler is None:
                    self._send_json(503, {
                        "ok": False,
                        "error": "scheduler is not enabled on this master",
                    })
                    return
                self._send_json(200, master._scheduler.scheduler_stats())

            elif path == f"{_API_V1}/autoscaler/status":
                if not self._check_auth("autoscaler:read"):
                    return
                if master._autoscaler is None:
                    self._send_json(503, {
                        "ok": False,
                        "error": "autoscaler is not enabled on this master",
                    })
                    return
                self._send_json(200, master._autoscaler.status())

            elif path == f"{_API_V1}/rollout/status":
                if not self._check_auth("rollout:read"):
                    return
                if master._rolling_updater is None:
                    self._send_json(503, {
                        "ok": False,
                        "error": "rolling_updater is not enabled on this master",
                    })
                    return
                self._send_json(200, master._rolling_updater.status())

            elif path == f"{_API_V1}/discovery/services":
                if not self._check_auth("discovery:read"):
                    return
                if master._service_discovery is None:
                    self._send_json(503, {
                        "ok": False,
                        "error": "service_discovery is not enabled on this master",
                    })
                    return
                self._send_json(200, master._service_discovery.summary())

            elif re.match(rf"{_API_V1}/discovery/services/([^/]+)$", path):
                if not self._check_auth("discovery:read"):
                    return
                if master._service_discovery is None:
                    self._send_json(503, {
                        "ok": False,
                        "error": "service_discovery is not enabled on this master",
                    })
                    return
                service = path.rsplit("/", 1)[-1]
                nodes = master._service_discovery.alive_nodes_for(service)
                self._send_json(200, {
                    "service": service,
                    "alive_count": len(nodes),
                    "nodes": nodes,
                })

            elif path == f"{_API_V1}/regions":
                if not self._check_auth("regions:read"):
                    return
                if master._multi_region is None:
                    self._send_json(503, {
                        "ok": False,
                        "error": "multi_region is not enabled on this master",
                    })
                    return
                self._send_json(200, master._multi_region.summary())

            elif re.match(rf"{_API_V1}/regions/([^/]+)$", path):
                if not self._check_auth("regions:read"):
                    return
                if master._multi_region is None:
                    self._send_json(503, {
                        "ok": False,
                        "error": "multi_region is not enabled on this master",
                    })
                    return
                region = path.rsplit("/", 1)[-1]
                nodes  = master._multi_region.alive_nodes_for_region(region)
                self._send_json(200, {
                    "region": region,
                    "alive_count": len(nodes),
                    "nodes": nodes,
                })

            elif path == f"{_API_V1}/breakers":
                if not self._check_auth("breakers:read"):
                    return
                if master._circuit_breaker is None:
                    self._send_json(503, {
                        "ok": False,
                        "error": "circuit_breaker is not enabled on this master",
                    })
                    return
                self._send_json(200, master._circuit_breaker.summary())

            elif re.match(rf"{_API_V1}/breakers/([^/]+)$", path):
                if not self._check_auth("breakers:read"):
                    return
                if master._circuit_breaker is None:
                    self._send_json(503, {
                        "ok": False,
                        "error": "circuit_breaker is not enabled on this master",
                    })
                    return
                node_id = path.rsplit("/", 1)[-1]
                state   = master._circuit_breaker.state_for(node_id)
                if state is None:
                    self._send_json(404, {
                        "ok": False,
                        "error": f"no breaker state for '{node_id}'",
                    })
                else:
                    self._send_json(200, state)

            elif path == f"{_API_V1}/ratelimits":
                if not self._check_auth("ratelimits:read"):
                    return
                if master._rate_limiter is None:
                    self._send_json(503, {
                        "ok": False,
                        "error": "rate_limiter is not enabled on this master",
                    })
                    return
                self._send_json(200, master._rate_limiter.summary())

            elif re.match(rf"{_API_V1}/ratelimits/([^/]+)$", path):
                if not self._check_auth("ratelimits:read"):
                    return
                if master._rate_limiter is None:
                    self._send_json(503, {
                        "ok": False,
                        "error": "rate_limiter is not enabled on this master",
                    })
                    return
                node_id = path.rsplit("/", 1)[-1]
                bucket  = master._rate_limiter.bucket_for(node_id)
                if bucket is None:
                    self._send_json(404, {
                        "ok": False,
                        "error": f"no rate-limit bucket for '{node_id}'",
                    })
                else:
                    self._send_json(200, bucket)

            elif path == f"{_API_V1}/canary/status":
                if not self._check_auth("canary:read"):
                    return
                if master._canary is None:
                    self._send_json(503, {
                        "ok": False,
                        "error": "canary is not enabled on this master",
                    })
                    return
                self._send_json(200, master._canary.status())

            elif path == f"{_API_V1}/observability/status":
                if not self._check_auth("observability:read"):
                    return
                if master._observability is None:
                    self._send_json(503, {
                        "ok": False,
                        "error": "observability is not enabled on this master",
                    })
                    return
                self._send_json(200, master._observability.summary())

            elif path == f"{_API_V1}/observability/logs":
                if not self._check_auth("observability:read"):
                    return
                if master._observability is None:
                    self._send_json(503, {
                        "ok": False,
                        "error": "observability is not enabled on this master",
                    })
                    return
                qs = urllib.parse.parse_qs(
                    urllib.parse.urlsplit(self.path).query
                )
                try:
                    limit = int(qs["limit"][0]) if "limit" in qs else 50
                except (ValueError, IndexError):
                    self._send_json(400, {"ok": False,
                        "error": "limit must be an integer"})
                    return
                if limit < 0:
                    self._send_json(400, {"ok": False, "error": "limit must be >= 0"})
                    return
                events = master._observability.events(
                    limit=limit,
                    trace_id=qs.get("trace_id", [None])[0],
                    event=qs.get("event", [None])[0],
                    node_id=qs.get("node_id", [None])[0],
                )
                self._send_json(200, {"events": events, "count": len(events)})

            elif path == f"{_API_V1}/webhooks":
                if not self._check_auth("webhooks:read"):
                    return
                if master._webhooks is None:
                    self._send_json(503, {
                        "ok": False,
                        "error": "webhooks is not enabled on this master",
                    })
                    return
                subs = master._webhooks.list_subscriptions()
                self._send_json(200, {"ok": True, "webhooks": subs, "count": len(subs)})

            elif path == f"{_API_V1}/webhooks/deliveries":
                if not self._check_auth("webhooks:read"):
                    return
                if master._webhooks is None:
                    self._send_json(503, {
                        "ok": False,
                        "error": "webhooks is not enabled on this master",
                    })
                    return
                qs = urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query)
                try:
                    limit = int(qs["limit"][0]) if "limit" in qs else 50
                except (ValueError, IndexError):
                    limit = 50
                deliveries = master._webhooks.deliveries(limit=limit)
                self._send_json(200, {"ok": True, "deliveries": deliveries, "count": len(deliveries)})

            elif path.startswith(f"{_API_V1}/webhooks/"):
                if not self._check_auth("webhooks:read"):
                    return
                if master._webhooks is None:
                    self._send_json(503, {
                        "ok": False,
                        "error": "webhooks is not enabled on this master",
                    })
                    return
                wh_id = path[len(f"{_API_V1}/webhooks/"):]
                sub = master._webhooks.get_subscription(wh_id)
                if sub is None:
                    self._send_json(404, {"ok": False, "error": f"webhook '{wh_id}' not found"})
                    return
                self._send_json(200, {"ok": True, "webhook": sub})

            elif path == f"{_API_V1}/metrics":
                if not self._check_auth("metrics:read"):
                    return
                self._send_text(200, master.prometheus_metrics(),
                                 "text/plain; version=0.0.4; charset=utf-8")

            elif path == f"{_API_V1}/nodes":
                if not self._check_auth("nodes:read"):
                    return

                qs = urllib.parse.parse_qs(
                    urllib.parse.urlsplit(self.path).query
                )
                status_filter = qs.get("status", [None])[0]
                if status_filter is not None:
                    requested = {s.strip() for s in status_filter.split(",") if s.strip()}
                    unknown = requested - _VALID_NODE_STATUSES
                    if unknown:
                        self._send_json(400, {
                            "ok": False,
                            "error": f"unknown status value(s): {', '.join(sorted(unknown))} "
                                     f"(valid: {', '.join(sorted(_VALID_NODE_STATUSES))})",
                        })
                        return

                try:
                    limit  = int(qs["limit"][0])  if "limit"  in qs else None
                    offset = int(qs["offset"][0]) if "offset" in qs else 0
                except (ValueError, IndexError):
                    self._send_json(400, {"ok": False,
                        "error": "limit and offset must be integers"})
                    return
                if limit is not None and limit < 0:
                    self._send_json(400, {"ok": False, "error": "limit must be >= 0"})
                    return
                if offset < 0:
                    self._send_json(400, {"ok": False, "error": "offset must be >= 0"})
                    return

                all_nodes = master.nodes(status=status_filter)
                total = len(all_nodes)
                page = (all_nodes[offset:offset + limit]
                        if limit is not None else all_nodes[offset:])

                self._send_json(200, {
                    "nodes": page,
                    "total": total,
                    "limit": limit,
                    "offset": offset,
                })

            elif re.match(rf"{_API_V1}/nodes/([^/]+)$", path):
                if not self._check_auth("nodes:read"):
                    return
                node_id = path.rsplit("/", 1)[-1]
                with master._lock:
                    node = master._nodes.get(node_id)
                if node:
                    self._send_json(200, node.to_dict())
                else:
                    self._send_json(404,
                        {"ok": False, "error": f"node '{node_id}' not found"})
            else:
                self._send_json(404, {"ok": False, "error": "not found"})


        def _ha_peer_ok(self) -> bool:
            """
            /ha/vote and /ha/sync can replace the node registry and the leader,
            so they must be authenticated. With a configured peer_token it is
            verified in constant time; without one they are only reachable when
            the master runs with no authentication at all (legacy open mode).
            """
            ha = master._ha
            if ha.has_peer_token():
                if ha.verify_peer_token(self.headers.get("X-Huddle-Peer-Token")):
                    return True
                self._send_json(401, {"ok": False, "error": "invalid or missing peer token"})
                return False
            if master._api_keys is None and master._jwt_manager is None:
                return True
            self._send_json(401, {"ok": False, "error": (
                "peer authentication required: configure ClusterHA(peer_token=...) "
                "on every master when API-key/JWT auth is enabled")})
            return False

        def do_POST(self) -> None:
            try:
                self._do_POST_impl()
            except _PayloadTooLarge:
                self.close_connection = True
                self._send_json(413, {"ok": False, "error": "request body too large"})

        def _do_POST_impl(self) -> None:
            path = self.path.split("?")[0]
            if master._observability is not None:
                self._trace_id = master._observability.start_trace(
                    self.headers.get("X-Trace-Id"))

            if path == f"{_API_V1}/ha/vote":
                if master._ha is None:
                    self._send_json(503, {"ok": False,
                        "error": "HA is not enabled"})
                    return
                if not self._ha_peer_ok():
                    return
                body = self._read_json()
                if body is None:
                    self._send_json(400, {"ok": False, "error": "invalid JSON"})
                    return
                result = master._ha.handle_vote_request(
                    candidate_id=body.get("candidate_id", ""),
                    candidate_term=body.get("candidate_term", 0),
                )
                self._send_json(400 if result.get("error") else 200, result)
                return

            elif path == f"{_API_V1}/ha/sync":
                if master._ha is None:
                    self._send_json(503, {"ok": False,
                        "error": "HA is not enabled"})
                    return
                if not self._ha_peer_ok():
                    return
                body = self._read_json()
                if body is None:
                    self._send_json(400, {"ok": False, "error": "invalid JSON"})
                    return
                result = master._ha.handle_append_entries(
                    leader_id=body.get("leader_id", ""),
                    leader_url=body.get("leader_url", ""),
                    term=body.get("term", 0),
                    state_snapshot=body.get("state_snapshot"),
                )
                self._send_json(400 if result.get("error") else 200, result)
                return

            elif path == f"{_API_V1}/auth/token":
                body = self._read_json()
                if body is None:
                    self._send_json(400, {"ok": False, "error": "invalid JSON"})
                    return
                if master._jwt_manager is None:
                    self._send_json(503, {"ok": False, "error": "JWT authentication not configured on master"})
                    return
                username = body.get("username") or body.get("client_id")
                password = body.get("password") or body.get("client_secret")
                if not username or not password:
                    self._send_json(400, {"ok": False, "error": "username and password required"})
                    return
                if (
                    not isinstance(username, str) or not isinstance(password, str)
                    or len(username) > 256 or len(password) > 1024
                ):
                    self._send_json(400, {"ok": False, "error": "username and password must be strings"})
                    return
                client_ip = self.client_address[0] if self.client_address else "?"
                if _login_blocked(client_ip, username):
                    self._send_json(429, {"ok": False, "error": "too many failed logins; retry later"})
                    return
                user_conf = master._jwt_users.get(username)
                stored = str((user_conf or {}).get("password", "")) if user_conf else ""
                # always run one constant-time compare (also for unknown users)
                pw_ok = hmac.compare_digest(
                    (stored or "\0unknown-user\0").encode("utf-8", "replace"),
                    password.encode("utf-8", "replace"),
                )
                if not user_conf or not pw_ok:
                    _login_failed(client_ip, username)
                    self._send_json(401, {"ok": False, "error": "invalid credentials"})
                    return
                _login_ok(client_ip, username)
                role = user_conf.get("role", "viewer")
                scopes = user_conf.get("scopes")
                tokens = master._jwt_manager.create_token_pair(sub=username, role=role, scopes=scopes)
                self._send_json(200, tokens)
                return

            elif path == f"{_API_V1}/auth/refresh":
                body = self._read_json()
                if body is None:
                    self._send_json(400, {"ok": False, "error": "invalid JSON"})
                    return
                if master._jwt_manager is None:
                    self._send_json(503, {"ok": False, "error": "JWT authentication not configured on master"})
                    return
                refresh_token = body.get("refresh_token")
                if not refresh_token or not isinstance(refresh_token, str):
                    self._send_json(400, {"ok": False, "error": "refresh_token required"})
                    return
                try:
                    tokens = master._jwt_manager.refresh(refresh_token)
                    self._send_json(200, tokens)
                except JWTAuthError as exc:
                    self._send_json(401, {"ok": False, "error": str(exc)})
                return

            elif path == f"{_API_V1}/nodes/join":
                if not self._check_auth("nodes:write"):
                    return
                if not self._check_leader():
                    return
                body = self._read_json()
                if body is None:
                    self._send_json(400, {"ok": False, "error": "invalid JSON"})
                    return
                result = master._handle_join(body, tls_client_cn=self._tls_client_cn())
                if result.get("ok"):
                    status = 200
                elif result.get("code") == "identity_mismatch":
                    status = 403
                else:
                    status = 400
                self._send_json(status, result)

            elif re.match(rf"{_API_V1}/nodes/([^/]+)/heartbeat$", path):
                if not self._check_auth("nodes:write"):
                    return
                if not self._check_leader():
                    return
                body = self._read_json()
                if body is None:
                    self._send_json(400, {"ok": False, "error": "invalid JSON"})
                    return
                parts = path.rsplit("/", 2)
                node_id = parts[-2]
                result = master._handle_heartbeat(node_id, body)
                self._send_json(200 if result.get("ok") else 404, result)

            elif path == f"{_API_V1}/scheduler/report":
                if not self._check_auth("scheduler:write"):
                    return
                if master._scheduler is None:
                    self._send_json(503, {
                        "ok": False,
                        "error": "scheduler is not enabled on this master",
                    })
                    return
                body = self._read_json()
                if body is None:
                    self._send_json(400, {"ok": False, "error": "invalid JSON"})
                    return
                node_id = (body.get("node_id") or "").strip()
                if not node_id:
                    self._send_json(400, {"ok": False,
                        "error": "node_id is required"})
                    return
                master._scheduler.record_report(
                    node_id=node_id,
                    duration_ms=body.get("duration_ms"),
                    success=bool(body.get("success", True)),
                )
                self._send_json(200, {"ok": True, "recorded": node_id})

            elif path in (
                f"{_API_V1}/rollout/start",
                f"{_API_V1}/rollout/pause",
                f"{_API_V1}/rollout/resume",
                f"{_API_V1}/rollout/abort",
            ):
                if not self._check_auth("rollout:control"):
                    return
                if master._rolling_updater is None:
                    self._send_json(503, {
                        "ok": False,
                        "error": "rolling_updater is not enabled on this master",
                    })
                    return
                action = path.rsplit("/", 1)[-1]
                if action == "start":
                    ok = master._rolling_updater.start_rollout()
                    self._send_json(200 if ok else 409, {
                        "ok": ok,
                        "error": None if ok else "a rollout is already in progress",
                    })
                elif action == "pause":
                    ok = master._rolling_updater.pause()
                    self._send_json(200 if ok else 409, {
                        "ok": ok,
                        "error": None if ok else "no running rollout to pause",
                    })
                elif action == "resume":
                    ok = master._rolling_updater.resume()
                    self._send_json(200 if ok else 409, {
                        "ok": ok,
                        "error": None if ok else "no paused rollout to resume",
                    })
                elif action == "abort":
                    ok = master._rolling_updater.abort()
                    self._send_json(200 if ok else 409, {
                        "ok": ok,
                        "error": None if ok else "no active rollout to abort",
                    })

            elif path == f"{_API_V1}/discovery/announce":
                if not self._check_auth("discovery:write"):
                    return
                if master._service_discovery is None:
                    self._send_json(503, {
                        "ok": False,
                        "error": "service_discovery is not enabled on this master",
                    })
                    return
                body = self._read_json()
                if body is None:
                    self._send_json(400, {"ok": False, "error": "invalid JSON"})
                    return
                node_id = (body.get("node_id") or "").strip()
                service = (body.get("service")  or "").strip()
                if not node_id or not service:
                    self._send_json(400, {"ok": False,
                        "error": "node_id and service are required"})
                    return
                master._service_discovery.announce(node_id, service)
                self._send_json(200, {"ok": True,
                    "node_id": node_id, "service": service})

            elif path == f"{_API_V1}/regions/announce":
                if not self._check_auth("regions:write"):
                    return
                if master._multi_region is None:
                    self._send_json(503, {
                        "ok": False,
                        "error": "multi_region is not enabled on this master",
                    })
                    return
                body = self._read_json()
                if body is None:
                    self._send_json(400, {"ok": False, "error": "invalid JSON"})
                    return
                node_id = (body.get("node_id") or "").strip()
                region  = (body.get("region")  or "").strip()
                if not node_id or not region:
                    self._send_json(400, {"ok": False,
                        "error": "node_id and region are required"})
                    return
                master._multi_region.announce(node_id, region)
                self._send_json(200, {"ok": True,
                    "node_id": node_id, "region": region})

            elif re.match(rf"{_API_V1}/breakers/([^/]+)/reset$", path):
                if not self._check_auth("breakers:reset"):
                    return
                if master._circuit_breaker is None:
                    self._send_json(503, {
                        "ok": False,
                        "error": "circuit_breaker is not enabled on this master",
                    })
                    return
                node_id = path.rsplit("/", 2)[-2]
                ok = master._circuit_breaker.reset(node_id)
                self._send_json(200 if ok else 404, {
                    "ok": ok,
                    "error": None if ok else f"no breaker state for '{node_id}'",
                })

            elif re.match(rf"{_API_V1}/ratelimits/([^/]+)/reset$", path):
                if not self._check_auth("ratelimits:reset"):
                    return
                if master._rate_limiter is None:
                    self._send_json(503, {
                        "ok": False,
                        "error": "rate_limiter is not enabled on this master",
                    })
                    return
                node_id = path.rsplit("/", 2)[-2]
                ok = master._rate_limiter.reset(node_id)
                self._send_json(200 if ok else 404, {
                    "ok": ok,
                    "error": None if ok else f"no bucket for '{node_id}'",
                })

            elif path in (
                f"{_API_V1}/canary/start",
                f"{_API_V1}/canary/advance",
                f"{_API_V1}/canary/promote",
                f"{_API_V1}/canary/abort",
            ):
                if not self._check_auth("canary:control"):
                    return
                if master._canary is None:
                    self._send_json(503, {
                        "ok": False,
                        "error": "canary is not enabled on this master",
                    })
                    return
                action = path.rsplit("/", 1)[-1]
                if action == "start":
                    body   = self._read_json() or {}
                    weight = body.get("weight")
                    ok     = master._canary.start(weight)
                    self._send_json(200 if ok else 409, {
                        "ok": ok,
                        "error": None if ok else "a deployment is already active",
                    })
                elif action == "advance":
                    ok = master._canary.advance()
                    self._send_json(200 if ok else 409, {
                        "ok": ok,
                        "error": None if ok else "no active deployment or already at max weight",
                    })
                elif action == "promote":
                    ok = master._canary.promote()
                    self._send_json(200 if ok else 409, {
                        "ok": ok,
                        "error": None if ok else "no active deployment to promote",
                    })
                elif action == "abort":
                    ok = master._canary.abort()
                    self._send_json(200 if ok else 409, {
                        "ok": ok,
                        "error": None if ok else "no active deployment to abort",
                    })

            elif path == f"{_API_V1}/canary/announce":
                if not self._check_auth("canary:control"):
                    return
                if master._canary is None:
                    self._send_json(503, {
                        "ok": False,
                        "error": "canary is not enabled on this master",
                    })
                    return
                body    = self._read_json()
                if body is None:
                    self._send_json(400, {"ok": False, "error": "invalid JSON"})
                    return
                node_id = (body.get("node_id") or "").strip()
                if not node_id:
                    self._send_json(400, {"ok": False,
                        "error": "node_id is required"})
                    return
                master._canary.announce_canary(node_id)
                self._send_json(200, {"ok": True, "node_id": node_id,
                    "tagged": "canary"})

            elif path == f"{_API_V1}/webhooks":
                if not self._check_auth("webhooks:write"):
                    return
                if master._webhooks is None:
                    self._send_json(503, {
                        "ok": False,
                        "error": "webhooks is not enabled on this master",
                    })
                    return
                body = self._read_json()
                if body is None or not isinstance(body, dict):
                    self._send_json(400, {"ok": False, "error": "invalid JSON body"})
                    return
                url = body.get("url")
                if not url:
                    self._send_json(400, {"ok": False, "error": "'url' is required"})
                    return
                try:
                    sub = master._webhooks.register(
                        url=url,
                        events=body.get("events"),
                        secret=body.get("secret"),
                        headers=body.get("headers"),
                    )
                    self._send_json(201, {"ok": True, "webhook": sub.to_dict()})
                except ValueError as ve:
                    self._send_json(400, {"ok": False, "error": str(ve)})

            elif path == f"{_API_V1}/webhooks/test":
                if not self._check_auth("webhooks:write"):
                    return
                if master._webhooks is None:
                    self._send_json(503, {
                        "ok": False,
                        "error": "webhooks is not enabled on this master",
                    })
                    return
                body = self._read_json() or {}
                target_id = body.get("webhook_id") if isinstance(body, dict) else None
                result = master._webhooks.test_ping(target_id=target_id)
                code = 200 if result.get("ok") else 400
                self._send_json(code, result)

            else:
                self._send_json(404, {"ok": False, "error": "not found"})


        def do_DELETE(self) -> None:
            path = self.path.split("?")[0]
            if master._observability is not None:
                self._trace_id = master._observability.start_trace(
                    self.headers.get("X-Trace-Id"))
            m = re.match(rf"{_API_V1}/nodes/([^/]+)$", path)
            if m:
                if not self._check_auth("nodes:write"):
                    return
                if not self._check_leader():
                    return
                node_id = m.group(1)
                result = master._handle_leave(node_id)
                self._send_json(200 if result.get("ok") else 404, result)

            elif re.match(
                rf"{_API_V1}/discovery/services/([^/]+)/([^/]+)$", path
            ):
                if not self._check_auth("discovery:write"):
                    return
                if master._service_discovery is None:
                    self._send_json(503, {
                        "ok": False,
                        "error": "service_discovery is not enabled on this master",
                    })
                    return
                parts   = path.rsplit("/", 2)
                service = parts[-2]
                node_id = parts[-1]
                ok = master._service_discovery.deregister(node_id, service)
                self._send_json(200 if ok else 404, {
                    "ok": ok,
                    "error": None if ok else f"'{node_id}' not registered for '{service}'",
                })

            elif path.startswith(f"{_API_V1}/webhooks/"):
                if not self._check_auth("webhooks:write"):
                    return
                if master._webhooks is None:
                    self._send_json(503, {
                        "ok": False,
                        "error": "webhooks is not enabled on this master",
                    })
                    return
                wh_id = path[len(f"{_API_V1}/webhooks/"):]
                ok = master._webhooks.unregister(wh_id)
                self._send_json(200 if ok else 404, {
                    "ok": ok,
                    "error": None if ok else f"webhook '{wh_id}' not found",
                })

            else:
                self._send_json(404, {"ok": False, "error": "not found"})

    master._http = http.server.ThreadingHTTPServer((master._host, master._port), _Handler)
    master._http.daemon_threads = True
    master._http.allow_reuse_address = True
    if master._tls_certfile:
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.load_cert_chain(certfile=master._tls_certfile, keyfile=master._tls_keyfile)
        if master._tls_ca_certs:
            ctx.load_verify_locations(cafile=master._tls_ca_certs)
            ctx.verify_mode = (
                ssl.CERT_REQUIRED if master._tls_require_client_cert
                else ssl.CERT_OPTIONAL
            )
        master._http.socket = ctx.wrap_socket(master._http.socket, server_side=True)
        logger.info(
            "MasterNode TLS enabled (client cert %s)",
            "required" if master._tls_require_client_cert else
            "optional" if master._tls_ca_certs else "not verified",
        )
    master._http_thread = threading.Thread(
        target=lambda: master._http.serve_forever(poll_interval=0.05),
        name="master-http",
        daemon=True,
    )
    master._http_thread.start()

