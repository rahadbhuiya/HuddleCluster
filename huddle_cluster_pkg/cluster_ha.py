"""
Raft-based leader election and state replication for MasterNode high availability.
"""

from __future__ import annotations

import hmac
import json
import logging
import os
import random
import tempfile
import threading
import time
import urllib.error
import urllib.request
from typing import Any, Dict, List, Optional

logger = logging.getLogger(__name__)

FOLLOWER  = "follower"
CANDIDATE = "candidate"
LEADER    = "leader"

PARTITION_HEALTHY           = "healthy"
PARTITION_MAJORITY_ACTIVE   = "majority_active"
PARTITION_ISOLATED_MINORITY = "isolated_minority"
PARTITION_HEALING           = "healing"


_MAX_SNAPSHOT_NODES = 10_000
_PEER_ID_MAX = 128


def _valid_peer_id(value: Any) -> bool:
    return isinstance(value, str) and 0 < len(value) <= _PEER_ID_MAX and value.isprintable()


def _valid_term(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and 0 <= value < 2**62


def _valid_leader_url(value: Any) -> bool:
    if not isinstance(value, str) or not value or len(value) > 2048:
        return False
    import urllib.parse as _up
    try:
        u = _up.urlparse(value)
    except ValueError:
        return False
    return u.scheme in ("http", "https") and bool(u.hostname)


class ClusterHA:
    """Simplified Raft HA layer with Split-Brain Detection & Auto-Healing. Attach to a MasterNode::"""

    def __init__(
        self,
        node_id: str,
        peers: Optional[List[str]] = None,
        election_timeout_sec: float = 2.0,
        heartbeat_interval_sec: float = 0.5,
        sync_interval_sec: float = 1.0,
        request_timeout_sec: float = 1.0,
        state_file: Optional[str] = None,
        quorum_timeout_sec: Optional[float] = None,
        auto_heal_enabled: bool = True,
        peer_token: Optional[str] = None,
    ) -> None:
        """
        Args:
            peer_token: shared secret that authenticates peer-to-peer RPCs
                (``/ha/vote`` and ``/ha/sync``). Sent as ``X-Huddle-Peer-Token``
                and verified in constant time. Required whenever the master has
                API-key / JWT auth enabled; all peers must use the same value.
        """
        self._peer_token       = peer_token or None
        self._id               = node_id
        self._peers            = list(peers or [])
        self._base_timeout     = election_timeout_sec
        self._hb_interval      = heartbeat_interval_sec
        self._sync_interval    = sync_interval_sec
        self._rpc_timeout      = request_timeout_sec
        self._state_file       = state_file
        self._state_write_lock = threading.Lock()

        self._term             = 0
        self._voted_for: Optional[str] = None
        self._role             = FOLLOWER
        self._leader_id: Optional[str] = None
        self._leader_url: Optional[str] = None
        self._votes_received: set = set()

        self._quorum_timeout_sec = (
            quorum_timeout_sec
            if quorum_timeout_sec is not None
            else (self._base_timeout * 1.5)
        )
        self._auto_heal_enabled  = auto_heal_enabled
        self._readonly           = False
        self._readonly_reason: Optional[str] = None
        self._split_brain_detected = False
        self._last_quorum_time   = time.time()
        self._active_peers: set  = set()
        self._partition_state    = PARTITION_HEALTHY
        self._split_brain_count  = 0
        self._heal_count         = 0

        if self._state_file:
            self._load_persisted_state()

        self._last_hb          = time.time()
        self._election_timeout = self._new_timeout()

        self._lock     = threading.RLock()
        self._running  = False
        self._master: Optional[Any] = None

        self._election_thread:  Optional[threading.Thread] = None
        self._heartbeat_thread: Optional[threading.Thread] = None
        self._sync_thread:      Optional[threading.Thread] = None

    
    

    def attach(self, master: Any, self_url: str) -> None:
        """Called automatically by MasterNode.start().
        ``self_url`` is the full base URL of this master, e.g. ``http://host1:7070``."""
        self._master   = master
        self._self_url = self_url.rstrip("/")
        self._running  = True

        self._election_thread = threading.Thread(
            target=self._election_loop,
            name=f"ha-election-{self._id}",
            daemon=True,
        )
        self._heartbeat_thread = threading.Thread(
            target=self._heartbeat_loop,
            name=f"ha-heartbeat-{self._id}",
            daemon=True,
        )
        self._sync_thread = threading.Thread(
            target=self._sync_loop,
            name=f"ha-sync-{self._id}",
            daemon=True,
        )
        for t in (self._election_thread, self._heartbeat_thread, self._sync_thread):
            t.start()

        if not self._peers:
            self._become_leader()

        logger.info(
            "ClusterHA '%s' started (peers=%d, timeout=%.1fs)",
            self._id, len(self._peers), self._base_timeout,
        )

    def stop(self) -> None:
        self._running = False

    
    

    def _load_persisted_state(self) -> None:
        try:
            with open(self._state_file, "r", encoding="utf-8") as fh:
                data = json.load(fh)
            self._term      = int(data.get("term", 0))
            self._voted_for = data.get("voted_for")
            logger.info(
                "HA '%s': restored persisted state from %s (term=%d, voted_for=%r)",
                self._id, self._state_file, self._term, self._voted_for,
            )
        except FileNotFoundError:
            pass
        except (json.JSONDecodeError, ValueError, OSError) as e:
            logger.warning(
                "HA '%s': could not read state_file %s (%s) — "
                "starting from term 0 as if fresh. If this master previously "
                "voted, it may be eligible to vote again in an old term.",
                self._id, self._state_file, e,
            )

    def _persist(self) -> None:
        """Atomically write {term, voted_for} to state_file. Caller must
        hold self._lock (so the values read here are consistent), but the
        actual file write happens outside contention on _state_write_lock.
        No-op if state_file wasn't configured."""
        if not self._state_file:
            return
        payload = {"term": self._term, "voted_for": self._voted_for}
        with self._state_write_lock:
            tmp_path = None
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
            except OSError as e:
                logger.error(
                    "HA '%s': failed to persist Raft state to %s: %s",
                    self._id, self._state_file, e,
                )
            finally:
                if tmp_path and os.path.exists(tmp_path):
                    try:
                        os.remove(tmp_path)
                    except OSError:
                        pass

    
    

    def is_leader(self) -> bool:
        with self._lock:
            if self._readonly or self._split_brain_detected:
                return False
            return self._role == LEADER

    def is_ready(self) -> bool:
        """Readiness predicate for cloud probes and load balancers. Returns True if: - Node is LEADER (actively serving and coordinating)"""
        with self._lock:
            if not self._running:
                return False
            if self._readonly or self._partition_state == PARTITION_ISOLATED_MINORITY:
                return False
            if self._role == LEADER:
                return True
            if self._role == FOLLOWER:
                return (not self._peers) or (self._leader_id is not None)
            return False

    def is_readonly(self) -> bool:
        """Return True if node is demoted to read-only due to partition or split-brain."""
        with self._lock:
            return self._readonly

    def is_split_brain(self) -> bool:
        """Return True if node has detected a cluster partition / split-brain hazard."""
        with self._lock:
            return self._split_brain_detected

    def partition_state(self) -> str:
        """Return current partition status ('healthy', 'majority_active', 'isolated_minority', 'healing')."""
        with self._lock:
            return self._partition_state

    def has_quorum(self) -> bool:
        """Return True if this node currently observes majority quorum."""
        with self._lock:
            if not self._peers:
                return True
            needed = (len(self._peers) + 1) // 2 + 1
            if self._role == LEADER:
                return (len(self._active_peers) + 1) >= needed
            recent_hb = (time.time() - self._last_hb) <= (self._base_timeout * 2)
            return (self._leader_id is not None) and recent_hb and (not self._readonly)

    def detect_split_brain(self) -> Dict[str, Any]:
        """
        Comprehensive diagnostic inspection of cluster partition and quorum health.
        """
        with self._lock:
            needed = (len(self._peers) + 1) // 2 + 1
            has_q = self.has_quorum()
            return {
                "is_split_brain":       self._split_brain_detected,
                "is_readonly":          self._readonly,
                "readonly_reason":      self._readonly_reason,
                "partition_state":      self._partition_state,
                "has_quorum":           has_q,
                "role":                 self._role,
                "reachable_peers":      sorted(self._active_peers),
                "reachable_peer_count": len(self._active_peers),
                "required_quorum":      needed,
                "total_cluster_size":   len(self._peers) + 1,
                "split_brain_count":    self._split_brain_count,
                "heal_count":           self._heal_count,
            }

    def enter_readonly_mode(self, reason: str = "manual") -> None:
        """
        Place node into safe read-only mode to prevent stale or conflicting writes.
        If current role is LEADER, steps down to FOLLOWER.
        """
        with self._lock:
            self._readonly = True
            self._readonly_reason = reason
            self._split_brain_detected = True
            self._partition_state = PARTITION_ISOLATED_MINORITY
            if self._role == LEADER:
                logger.warning(
                    "HA '%s': entering read-only mode (%s) — stepping down from leader",
                    self._id, reason,
                )
                self._role = FOLLOWER
                self._leader_id = None
                self._leader_url = None
                self._reset_timeout()
            else:
                logger.warning(
                    "HA '%s': entering read-only mode (%s)", self._id, reason
                )

    def exit_readonly_mode(self) -> None:
        """Manually or programmatically lift read-only mode."""
        with self._lock:
            self._readonly = False
            self._readonly_reason = None
            self._split_brain_detected = False
            self._partition_state = PARTITION_HEALTHY
            logger.info("HA '%s': exited read-only mode", self._id)

    def auto_heal(self) -> bool:
        """
        Attempt auto-healing by checking if quorum or legitimate leader has returned.
        Returns True if healed, False otherwise.
        """
        with self._lock:
            if not self._auto_heal_enabled:
                return False
            if not (self._readonly or self._split_brain_detected):
                return True
            if not self._peers or (self._leader_id is not None and (time.time() - self._last_hb <= self._base_timeout * 2)):
                self._trigger_auto_heal("leader_heartbeat_verified")
                return True
            return False

    def _trigger_auto_heal(self, reason: str, leader_id: Optional[str] = None) -> None:
        """Caller must hold self._lock (or call from single-threaded lock context)."""
        self._readonly = False
        self._readonly_reason = None
        self._split_brain_detected = False
        self._partition_state = PARTITION_HEALTHY
        self._heal_count += 1
        logger.info(
            "HA '%s': AUTO-HEAL SUCCEEDED (%s, leader=%s). Normal cluster operations restored.",
            self._id, reason, leader_id or self._leader_id,
        )

    def role(self) -> str:
        with self._lock:
            return self._role

    def leader_url(self) -> Optional[str]:
        with self._lock:
            return self._leader_url

    def status(self) -> Dict[str, Any]:
        with self._lock:
            needed = (len(self._peers) + 1) // 2 + 1
            has_q = self.has_quorum()
            return {
                "node_id":              self._id,
                "role":                 self._role,
                "term":                 self._term,
                "leader_id":            self._leader_id,
                "leader_url":           self._leader_url,
                "peers":                self._peers,
                "peer_count":           len(self._peers),
                "self_url":             getattr(self, "_self_url", None),
                "readonly":             self._readonly,
                "readonly_reason":      self._readonly_reason,
                "split_brain":          self._split_brain_detected,
                "partition_state":      self._partition_state,
                "has_quorum":           has_q,
                "reachable_peer_count": len(self._active_peers),
                "required_quorum":      needed,
                "split_brain_count":    self._split_brain_count,
                "heal_count":           self._heal_count,
            }

    
    

    def has_peer_token(self) -> bool:
        return self._peer_token is not None

    def verify_peer_token(self, presented: Optional[str]) -> bool:
        """Constant-time check of the ``X-Huddle-Peer-Token`` header."""
        if self._peer_token is None or not isinstance(presented, str):
            return False
        return hmac.compare_digest(self._peer_token.encode(), presented.encode("utf-8", "replace"))

    def handle_vote_request(
        self, candidate_id: str, candidate_term: int
    ) -> Dict[str, Any]:
        """RequestVote RPC handler."""
        if not _valid_peer_id(candidate_id) or not _valid_term(candidate_term):
            return {"vote_granted": False, "term": self._term, "error": "invalid request"}
        with self._lock:
            if candidate_term < self._term:
                return {"vote_granted": False, "term": self._term}

            if candidate_term > self._term:
                self._step_down(candidate_term)

            can_vote = (
                self._voted_for is None
                or self._voted_for == candidate_id
            )
            if can_vote:
                self._voted_for = candidate_id
                self._persist()
                self._reset_timeout()
                logger.info(
                    "HA '%s': voted for '%s' in term %d",
                    self._id, candidate_id, self._term,
                )
                return {"vote_granted": True, "term": self._term}

            return {"vote_granted": False, "term": self._term}

    def handle_append_entries(
        self, leader_id: str, leader_url: str, term: int,
        state_snapshot: Optional[Dict] = None,
    ) -> Dict[str, Any]:
        """AppendEntries RPC handler (heartbeat + optional state sync)."""
        if (
            not _valid_peer_id(leader_id)
            or not _valid_term(term)
            or not (leader_url == "" or _valid_leader_url(leader_url))
            or (state_snapshot is not None and not isinstance(state_snapshot, dict))
            or (isinstance(state_snapshot, dict) and len(state_snapshot) > _MAX_SNAPSHOT_NODES)
        ):
            return {"success": False, "term": self._term, "error": "invalid request"}
        with self._lock:
            if term < self._term:
                return {"success": False, "term": self._term}

            if term > self._term:
                self._step_down(term)

            self._leader_id  = leader_id
            self._leader_url = leader_url
            self._role       = FOLLOWER
            self._reset_timeout()

            if self._auto_heal_enabled and (self._readonly or self._split_brain_detected):
                self._trigger_auto_heal("reconnected_to_leader", leader_id)

        if state_snapshot is not None:
            self._apply_snapshot(state_snapshot)

        return {"success": True, "term": term}

    
    

    def _apply_snapshot(self, snapshot: Dict) -> None:
        """Overwrite local node registry with the leader's snapshot."""
        if self._master is None:
            return
        try:
            from huddle_cluster_pkg.cluster_master import NodeRecord, _NODE_ID_RE, _valid_address
            new_nodes = {}
            for node_id, nd in snapshot.items():
                port = nd.get("port") if isinstance(nd, dict) else None
                if (
                    not isinstance(nd, dict)
                    or not isinstance(node_id, str)
                    or nd.get("node_id") != node_id
                    or not _NODE_ID_RE.match(node_id)
                    or not isinstance(nd.get("address"), str)
                    or not _valid_address(nd["address"])
                    or isinstance(port, bool) or not isinstance(port, int) or not 1 <= port <= 65535
                    or not isinstance(nd.get("metadata", {}), dict)
                ):
                    logger.warning("HA '%s': ignoring invalid node entry in snapshot", self._id)
                    continue
                rec = NodeRecord(
                    node_id         = nd["node_id"],
                    address         = nd["address"],
                    port            = nd["port"],
                    metadata        = nd.get("metadata", {}),
                    status          = nd.get("status", "alive"),
                    heartbeat_count = nd.get("heartbeat_count", 0),
                    death_count     = nd.get("death_count", 0),
                )
                if "last_heartbeat" in nd:
                    rec.last_heartbeat = nd["last_heartbeat"]
                if "joined_at" in nd:
                    rec.joined_at = nd["joined_at"]
                new_nodes[node_id] = rec

            with self._master._lock:
                self._master._nodes = new_nodes
            logger.debug(
                "HA '%s': applied snapshot (%d nodes)", self._id, len(new_nodes)
            )
        except Exception:
            logger.exception("HA '%s': failed to apply snapshot", self._id)

    def _build_snapshot(self) -> Dict:
        """Serialise the local node registry for replication."""
        if self._master is None:
            return {}
        with self._master._lock:
            return {
                nid: nd.to_dict()
                for nid, nd in self._master._nodes.items()
            }

    
    

    def _election_loop(self) -> None:
        while self._running:
            time.sleep(0.05)
            with self._lock:
                role    = self._role
                elapsed = time.time() - self._last_hb
                timeout = self._election_timeout

            if role == FOLLOWER and elapsed > timeout:
                self._start_election()
            elif role == CANDIDATE and elapsed > timeout:
                self._start_election()

    def _start_election(self) -> None:
        with self._lock:
            self._term        += 1
            self._role         = CANDIDATE
            self._voted_for    = self._id
            self._persist()
            self._votes_received = {self._id}
            self._leader_id   = None
            self._leader_url  = None
            self._reset_timeout()
            term       = self._term
            candidates = list(self._peers)

        logger.info(
            "HA '%s': starting election for term %d (%d peer(s))",
            self._id, term, len(candidates),
        )

        votes   = 1
        needed  = (len(self._peers) + 1) // 2 + 1

        for peer_url in candidates:
            try:
                resp = self._rpc_post(
                    peer_url + "/v1/ha/vote",
                    {"candidate_id": self._id, "candidate_term": term},
                )
                if resp.get("term", 0) > term:
                    with self._lock:
                        self._step_down(resp["term"])
                    return
                if resp.get("vote_granted"):
                    votes += 1
            except Exception:
                pass

        if votes >= needed:
            self._become_leader()
        else:
            logger.info(
                "HA '%s': election failed (%d/%d votes)", self._id, votes, needed
            )

    def _become_leader(self) -> None:
        with self._lock:
            self._role         = LEADER
            self._leader_id    = self._id
            self._leader_url   = getattr(self, "_self_url", None)
            self._reset_timeout()
            term = self._term
        logger.info(
            "HA '%s': became LEADER for term %d", self._id, self._term
        )
        snapshot = self._build_snapshot()
        for peer_url in self._peers:
            try:
                self._rpc_post(
                    peer_url + "/v1/ha/sync",
                    {
                        "leader_id":      self._id,
                        "leader_url":     getattr(self, "_self_url", ""),
                        "term":           term,
                        "state_snapshot": snapshot,
                    },
                )
            except Exception:
                pass


    

    def _heartbeat_loop(self) -> None:
        while self._running:
            time.sleep(self._hb_interval)
            if not self._running:
                break
            with self._lock:
                if self._role != LEADER:
                    continue
                term = self._term

            active_in_round: set = set()
            stepped_down = False
            for peer_url in self._peers:
                try:
                    resp = self._rpc_post(
                        peer_url + "/v1/ha/sync",
                        {
                            "leader_id":  self._id,
                            "leader_url": getattr(self, "_self_url", ""),
                            "term":       term,
                        },
                    )
                    if resp.get("term", 0) > term:
                        with self._lock:
                            self._step_down(resp["term"])
                        stepped_down = True
                        break
                    if resp.get("success"):
                        active_in_round.add(peer_url)
                except Exception:
                    pass

            if stepped_down:
                continue

            with self._lock:
                if self._role != LEADER:
                    continue
                self._active_peers = active_in_round
                needed = (len(self._peers) + 1) // 2 + 1
                total_reachable = len(active_in_round) + 1

                if total_reachable >= needed:
                    self._last_quorum_time = time.time()
                    if self._split_brain_detected or self._readonly:
                        self._trigger_auto_heal("quorum_restored")
                    else:
                        self._partition_state = (
                            PARTITION_HEALTHY
                            if len(active_in_round) == len(self._peers)
                            else PARTITION_MAJORITY_ACTIVE
                        )
                else:
                    elapsed = time.time() - self._last_quorum_time
                    if elapsed >= self._quorum_timeout_sec:
                        self._split_brain_count += 1
                        self.enter_readonly_mode(
                            f"quorum_lost_{total_reachable}_of_{needed}_nodes_reachable"
                        )

    
    

    def _sync_loop(self) -> None:
        while self._running:
            time.sleep(self._sync_interval)
            if not self._running:
                break
            with self._lock:
                if self._role != LEADER:
                    continue
                term = self._term

            snapshot = self._build_snapshot()
            for peer_url in self._peers:
                try:
                    self._rpc_post(
                        peer_url + "/v1/ha/sync",
                        {
                            "leader_id":      self._id,
                            "leader_url":     getattr(self, "_self_url", ""),
                            "term":           term,
                            "state_snapshot": snapshot,
                        },
                    )
                except Exception:
                    pass

    
    

    def _step_down(self, new_term: int) -> None:
        """Revert to follower with a higher term.  Caller must hold lock."""
        self._term       = new_term
        self._role       = FOLLOWER
        self._voted_for  = None
        self._persist()
        self._leader_id  = None
        self._leader_url = None
        self._reset_timeout()
        logger.info(
            "HA '%s': stepped down to follower (new term %d)",
            self._id, new_term,
        )

    def _reset_timeout(self) -> None:
        """Caller must hold lock (or call from single-threaded context)."""
        self._last_hb          = time.time()
        self._election_timeout = self._new_timeout()

    def _new_timeout(self) -> float:
        """Randomised election timeout in [base, 2×base]."""
        return self._base_timeout * (1.0 + random.random())

    def _rpc_post(self, url: str, payload: Dict) -> Dict:
        data = json.dumps(payload).encode()
        req  = urllib.request.Request(url, data=data, method="POST")
        req.add_header("Content-Type", "application/json")
        if self._peer_token:
            req.add_header("X-Huddle-Peer-Token", self._peer_token)
        with urllib.request.urlopen(req, timeout=self._rpc_timeout) as r:
            return json.loads(r.read())