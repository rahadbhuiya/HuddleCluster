"""
Regression tests for the second audit round.

  * /ha/vote and /ha/sync require a peer token (registry-takeover fix)
  * JWT: exact admin role, reserved claims, claim type checks, issuer check
  * /auth/token: brute-force throttle, type checks
  * heartbeat metrics sanitising (stored-XSS vector) + UI escaping
  * admin API: token, CSRF (Origin), DNS-rebinding (Host), NaN/inf params
  * dashboard: a connected SSE viewer no longer blocks others / stop()
  * finite-number validation (weights, ramps, latency samples)
  * gossip table bounded and expiring
"""

import http.client
import json
import socket
import threading
import time
import unittest
import urllib.error
import urllib.request

from huddle_cluster import GossipAgent, HuddleCluster, Server
from huddle_cluster_pkg.auth import (
    JWTInvalidClaimsError,
    JWTManager,
    TokenClaims,
)
from huddle_cluster_pkg.cluster_ha import ClusterHA
from huddle_cluster_pkg.cluster_master import MasterNode, _sanitize_metrics


def _free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


def _post(port, path, payload, headers=None):
    data = json.dumps(payload).encode()
    req = urllib.request.Request(f"http://127.0.0.1:{port}/v1{path}", data=data, method="POST")
    req.add_header("Content-Type", "application/json")
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    try:
        with urllib.request.urlopen(req, timeout=4) as r:
            return r.status, json.loads(r.read())
    except urllib.error.HTTPError as e:
        try:
            return e.code, json.loads(e.read() or b"{}")
        except ValueError:
            return e.code, {}


def _cluster(n=3):
    c = HuddleCluster(min_inner_size=1, max_inner_size=3)
    for i in range(n):
        c.add_server(Server(f"s{i}", "127.0.0.1", 8000 + i), force_inner=True)
    return c


SNAP = {"evil": {"node_id": "evil", "address": "6.6.6.6", "port": 6666}}


# ---------------------------------------------------------------- HA peers
class TestHAPeerAuth(unittest.TestCase):
    def _master(self, **kw):
        port = _free_port()
        ha = kw.pop("ha")
        m = MasterNode(host="127.0.0.1", port=port, ha=ha, **kw)
        m.start()
        time.sleep(0.2)
        self.addCleanup(m.stop)
        return m, ha, port

    def test_unauthenticated_sync_cannot_take_over_registry(self):
        m, ha, port = self._master(ha=ClusterHA(node_id="n1"), api_keys={"k": "admin"})
        status, _ = _post(port, "/ha/sync", {"leader_id": "x", "leader_url": "http://6.6.6.6:1",
                                             "term": 999, "state_snapshot": SNAP})
        self.assertEqual(status, 401)
        self.assertEqual(m._nodes, {})
        self.assertLess(ha._term, 999)

    def test_unauthenticated_vote_rejected_when_auth_enabled(self):
        _, ha, port = self._master(ha=ClusterHA(node_id="n1"), api_keys={"k": "admin"})
        status, _ = _post(port, "/ha/vote", {"candidate_id": "x", "candidate_term": 10 ** 9})
        self.assertEqual(status, 401)
        self.assertLess(ha._term, 10 ** 9)

    def test_peer_token_required_and_accepted(self):
        m, ha, port = self._master(ha=ClusterHA(node_id="n1", peer_token="peer-secret"))
        body = {"leader_id": "n2", "leader_url": "http://10.0.0.2:7070", "term": 5,
                "state_snapshot": SNAP}
        self.assertEqual(_post(port, "/ha/sync", body)[0], 401)
        self.assertEqual(_post(port, "/ha/sync", body, {"X-Huddle-Peer-Token": "wrong"})[0], 401)
        status, res = _post(port, "/ha/sync", body, {"X-Huddle-Peer-Token": "peer-secret"})
        self.assertEqual(status, 200, res)
        self.assertIn("evil", m._nodes)

    def test_snapshot_entries_are_validated(self):
        m, ha, port = self._master(ha=ClusterHA(node_id="n1", peer_token="t"))
        bad = {
            "ok-1": {"node_id": "ok-1", "address": "10.0.0.1", "port": 80},
            "x y": {"node_id": "x y", "address": "10.0.0.2", "port": 80},
            "mismatch": {"node_id": "other", "address": "10.0.0.3", "port": 80},
            "badaddr": {"node_id": "badaddr", "address": "http://evil", "port": 80},
            "badport": {"node_id": "badport", "address": "10.0.0.4", "port": True},
        }
        _post(port, "/ha/sync", {"leader_id": "n2", "leader_url": "", "term": 1,
                                 "state_snapshot": bad}, {"X-Huddle-Peer-Token": "t"})
        self.assertEqual(sorted(m._nodes), ["ok-1"])

    def test_malformed_terms_return_400_not_crash(self):
        _, _, port = self._master(ha=ClusterHA(node_id="n1", peer_token="t"))
        h = {"X-Huddle-Peer-Token": "t"}
        self.assertEqual(_post(port, "/ha/sync", {"leader_id": "n2", "term": "abc"}, h)[0], 400)
        self.assertEqual(_post(port, "/ha/vote", {"candidate_id": "n2", "candidate_term": -1}, h)[0], 400)
        self.assertEqual(_post(port, "/ha/sync", {"leader_id": "n2", "term": 1,
                                                  "leader_url": "file:///etc/passwd"}, h)[0], 400)

    def test_legacy_open_mode_still_works_without_any_auth(self):
        _, ha, port = self._master(ha=ClusterHA(node_id="n1"))
        status, _ = _post(port, "/ha/vote", {"candidate_id": "n2", "candidate_term": 1})
        self.assertEqual(status, 200)

    def test_outgoing_rpc_carries_peer_token(self):
        ha = ClusterHA(node_id="n1", peer_token="peer-secret")
        seen = {}

        class _Resp:
            def __enter__(s): return s
            def __exit__(s, *a): return False
            def read(s): return b"{}"

        import huddle_cluster_pkg.cluster_ha as mod
        orig = mod.urllib.request.urlopen
        mod.urllib.request.urlopen = lambda req, timeout=None: (seen.update(dict(req.header_items())), _Resp())[1]
        try:
            ha._rpc_post("http://127.0.0.1:1/v1/ha/vote", {"a": 1})
        finally:
            mod.urllib.request.urlopen = orig
        self.assertEqual(seen.get("X-huddle-peer-token"), "peer-secret")


# --------------------------------------------------------------------- JWT
class TestJWTHardening(unittest.TestCase):
    def setUp(self):
        self.m = JWTManager(secret_key="k" * 32)

    def test_admin_role_is_exact_match(self):
        for role in ("nonadmin", "sysadmin", "admin-readonly", "Administrator", "viewer"):
            c = self.m.decode_and_verify(
                self.m.create_access_token("u", role=role, scopes=["status:read"]))
            self.assertFalse(c.has_permission("nodes:write"), role)
        c = self.m.decode_and_verify(self.m.create_access_token("u", role="admin"))
        self.assertTrue(c.has_permission("nodes:write"))

    def test_string_scopes_do_not_grant_substring_access(self):
        c = TokenClaims(sub="u", role="viewer", scopes="small-read", exp=2 ** 40, iat=0, iss="x")
        self.assertFalse(c.has_permission("nodes:write"))

    def test_reserved_claims_cannot_be_overridden(self):
        for claim in ("role", "scopes", "exp", "token_type", "sub"):
            with self.assertRaises(ValueError):
                self.m.create_access_token("u", custom_claims={claim: "x"})
        tok = self.m.create_access_token("u", custom_claims={"tenant": "acme"})
        self.assertTrue(tok)

    def _forge(self, payload):
        import base64, hashlib, hmac
        b = lambda d: base64.urlsafe_b64encode(d).rstrip(b"=").decode()
        h = b(json.dumps({"alg": "HS256", "typ": "JWT"}).encode())
        p = b(json.dumps(payload).encode())
        sig = b(hmac.new(self.m._secret, f"{h}.{p}".encode(), hashlib.sha256).digest())
        return f"{h}.{p}.{sig}"

    def test_claim_type_checks(self):
        base = {"sub": "u", "role": "viewer", "scopes": [], "exp": 2 ** 40, "iat": 1,
                "iss": "huddle-cluster", "token_type": "access"}
        for patch_ in ({"exp": "9999999999"}, {"scopes": "*:*"}, {"scopes": [1]},
                       {"role": ["admin"]}, {"iss": "someone-else"}, {"exp": True}):
            with self.assertRaises(JWTInvalidClaimsError, msg=str(patch_)):
                self.m.decode_and_verify(self._forge({**base, **patch_}))
        self.m.decode_and_verify(self._forge(base))   # control: valid token passes

    def test_non_string_token_rejected_cleanly(self):
        from huddle_cluster_pkg.auth import JWTAuthError
        with self.assertRaises(JWTAuthError):
            self.m.decode_and_verify(12345)


# ------------------------------------------------------------ /auth/token
class TestLoginThrottle(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.port = _free_port()
        cls.master = MasterNode(host="127.0.0.1", port=cls.port, jwt_secret="s" * 32,
                                jwt_users={"alice": {"password": "pw-ok", "role": "viewer"}})
        cls.master.start()
        time.sleep(0.2)

    @classmethod
    def tearDownClass(cls):
        cls.master.stop()

    def test_non_string_credentials_rejected_400(self):
        self.assertEqual(_post(self.port, "/auth/token", {"username": ["a"], "password": "x"})[0], 400)
        self.assertEqual(_post(self.port, "/auth/token", {"username": "a", "password": {"x": 1}})[0], 400)

    def test_non_string_refresh_token_rejected_400(self):
        self.assertEqual(_post(self.port, "/auth/refresh", {"refresh_token": 5})[0], 400)

    def test_brute_force_is_throttled_and_success_works_before(self):
        self.assertEqual(_post(self.port, "/auth/token", {"username": "alice", "password": "pw-ok"})[0], 200)
        codes = [_post(self.port, "/auth/token", {"username": "bob", "password": f"guess{i}"})[0]
                 for i in range(8)]
        self.assertEqual(codes[:5], [401] * 5)
        self.assertIn(429, codes[5:])


# ------------------------------------------------------ heartbeat / metrics
class TestMetricsSanitising(unittest.TestCase):
    def test_sanitize_metrics(self):
        raw = {"ok": 1.5, "flag": True, "s": "x" * 1000, "nan": float("nan"),
               "inf": float("inf"), "nested": {"a": 1}, "list": [1], "": 1, 5: 1,
               "k" * 100: 1}
        out = _sanitize_metrics(raw)
        self.assertEqual(sorted(out), ["flag", "ok", "s"])
        self.assertEqual(len(out["s"]), 256)

    def test_sanitize_bounds_key_count_and_type(self):
        self.assertEqual(len(_sanitize_metrics({f"m{i}": i for i in range(500)})), 64)
        self.assertEqual(_sanitize_metrics([1, 2]), {})
        self.assertEqual(_sanitize_metrics(None), {})

    def test_heartbeat_stores_sanitised_metrics(self):
        m = MasterNode(host="127.0.0.1", port=0)
        m._handle_join({"node_id": "n1", "address": "10.0.0.1", "port": 80})
        m._handle_heartbeat("n1", {"metrics": {"<img src=x onerror=alert(1)>": {"a": 1},
                                               "cpu": 0.5, "bad": float("nan")}})
        self.assertEqual(m._nodes["n1"].metrics, {"cpu": 0.5})

    def test_master_ui_escapes_agent_controlled_fields(self):
        from huddle_cluster_pkg import master_ui
        html = master_ui.render_dashboard_html()
        for raw in ("${n.node_id}", "${n.address}", "${n.status}"):
            self.assertNotIn(raw, html)
        self.assertIn("esc(n.node_id)", html)


# -------------------------------------------------------------- admin API
class TestAdminApiHardening(unittest.TestCase):
    def _req(self, port, method, path, headers=None):
        c = http.client.HTTPConnection("127.0.0.1", port, timeout=4)
        c.request(method, path, headers=headers or {})
        r = c.getresponse()
        r.read()
        c.close()
        return r.status

    def test_cross_origin_post_rejected_without_token(self):
        c = _cluster()
        port = c.serve_admin(port=0)
        self.addCleanup(c.stop_admin)
        self.assertEqual(self._req(port, "POST", "/admin/evict/s0",
                                   {"Origin": "http://evil.example"}), 403)
        self.assertTrue(any(s.id == "s0" for s in c._inner_ring))
        self.assertEqual(self._req(port, "POST", "/admin/clear_affinity"), 200)

    def test_foreign_host_header_rejected_on_loopback(self):
        c = _cluster()
        port = c.serve_admin(port=0)
        self.addCleanup(c.stop_admin)
        self.assertEqual(self._req(port, "GET", "/admin/health", {"Host": "evil.example"}), 403)
        self.assertEqual(self._req(port, "GET", "/admin/health"), 200)

    def test_auth_token(self):
        c = _cluster()
        port = c.serve_admin(port=0, auth_token="tok-123")
        self.addCleanup(c.stop_admin)
        self.assertEqual(self._req(port, "GET", "/admin/health"), 401)
        self.assertEqual(self._req(port, "GET", "/admin/health", {"Authorization": "Bearer nope"}), 401)
        self.assertEqual(self._req(port, "GET", "/admin/health", {"Authorization": "Bearer tok-123"}), 200)
        self.assertEqual(self._req(port, "POST", "/admin/clear_affinity", {"X-Admin-Token": "tok-123"}), 200)

    def test_non_finite_ramp_params_rejected(self):
        c = _cluster()
        port = c.serve_admin(port=0)
        self.addCleanup(c.stop_admin)
        for q in ("target=inf", "initial=nan", "ramp_sec=nan", "initial=-inf"):
            self.assertEqual(self._req(port, "POST", f"/admin/ramp/s0?{q}"), 400, q)
        self.assertEqual(self._req(port, "POST", "/admin/ramp/s0?initial=0.1&target=1&ramp_sec=5"), 200)


# --------------------------------------------------------------- dashboard
class TestDashboard(unittest.TestCase):
    def test_sse_viewer_does_not_block_others_or_stop(self):
        c = _cluster()
        port = c.serve_dashboard(port=0)
        viewer = socket.create_connection(("127.0.0.1", port), timeout=3)
        viewer.sendall(b"GET /dashboard/stream HTTP/1.0\r\n\r\n")
        time.sleep(0.4)
        try:
            t0 = time.monotonic()
            urllib.request.urlopen(f"http://127.0.0.1:{port}/dashboard/snapshot", timeout=3).read()
            self.assertLess(time.monotonic() - t0, 2.0)
            done = threading.Event()
            threading.Thread(target=lambda: (c.stop_dashboard(), done.set()), daemon=True).start()
            self.assertTrue(done.wait(6), "stop_dashboard() hung while a viewer was connected")
        finally:
            viewer.close()

    def test_dashboard_html_escapes_server_ids(self):
        import re
        src = open(__import__("huddle_cluster").__file__, encoding="utf-8").read()
        script = re.search(r"<script>(.*?)</script>", src, re.S).group(1)
        self.assertNotIn("${s.id}", script)
        self.assertIn("esc(s.id)", script)


# ------------------------------------------------------ finite-number input
class TestFiniteInputs(unittest.TestCase):
    def test_server_weight_must_be_finite(self):
        for w in (float("inf"), float("nan")):
            with self.assertRaises(ValueError):
                Server("a", "h", 1, weight=w)

    def test_ramp_rejects_non_finite(self):
        c = _cluster()
        for args in ((float("nan"), 1.0, 5.0), (0.5, float("inf"), 5.0), (0.5, 1.0, float("nan"))):
            with self.assertRaises(ValueError):
                c.start_traffic_ramp("s0", *args)

    def test_bad_latency_samples_are_ignored(self):
        m = Server("a", "h", 1).metrics
        for v in (float("nan"), float("inf"), -5.0, "x", None):
            m.record_latency(v)
        self.assertEqual(len(m._latency_window), 0)
        m.record_latency(12.0)
        self.assertEqual(m.avg_response_ms, 12.0)


# ------------------------------------------------------------------ gossip
class TestGossipBounds(unittest.TestCase):
    def test_peer_table_is_capped(self):
        g = GossipAgent("me")
        g.MAX_PEERS = 50
        for i in range(2000):
            g._ingest(json.dumps({"node_id": f"p{i}", "servers": []}).encode())
        self.assertLessEqual(len(g.peer_states()), 50)

    def test_invalid_datagrams_ignored(self):
        g = GossipAgent("me")
        for raw in (b"\xff\xfe", b"[1,2]", b'{"node_id": 5}', b'{"node_id": "a", "servers": "x"}',
                    b'{"node_id": "me", "servers": []}', b'{"node_id": "' + b"a" * 200 + b'"}'):
            g._ingest(raw)
        self.assertEqual(g.peer_states(), {})

    def test_silent_peers_expire(self):
        g = GossipAgent("me")
        g.PEER_TTL_SEC = 0.05
        g._ingest(b'{"node_id": "old", "servers": []}')
        time.sleep(0.1)
        g._ingest(b'{"node_id": "new", "servers": []}')
        self.assertEqual(sorted(g.peer_states()), ["new"])


if __name__ == "__main__":
    unittest.main()
