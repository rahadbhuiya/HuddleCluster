"""
Cluster-level thermal-fitness scheduler for workload placement.
"""

from __future__ import annotations

import logging
import math
import threading
import time
from collections import OrderedDict, deque
from typing import Any, Dict, List, Optional

logger = logging.getLogger(__name__)


def _node_fitness(node_dict: Dict[str, Any], now: float) -> float:
    """Return a fitness score for a single node (higher = better candidate)."""
    status = node_dict.get("status", "dead")
    if status in ("dead", "leaving"):
        return -1.0

    last_seen = float(node_dict.get("last_seen_ago_sec", 0))
    death_count = int(node_dict.get("death_count", 0))
    hb_count = int(node_dict.get("heartbeat_count", 0))
    metrics = node_dict.get("metrics") or {}

    freshness = max(0.0, 1.0 - last_seen / 60.0)

    stability = max(0.1, 1.0 / (1.0 + death_count))

    quarantine_factor = 0.5 if status == "quarantined" else 1.0

    rps = metrics.get("requests_per_sec")
    if rps is not None:
        try:
            rps_val = float(rps)
            if not math.isfinite(rps_val):
                load_factor = 1.0
            else:
                load_factor = max(0.1, 1.0 / (1.0 + max(0.0, rps_val) / 100.0))
        except (TypeError, ValueError):
            load_factor = 1.0
    else:
        load_factor = 1.0

    warmup = 1.0 + max(0.0, 1.0 - hb_count / 50.0) * 0.2

    score = freshness * stability * quarantine_factor * load_factor * warmup
    return round(score, 4)


class ClusterScheduler:
    """Thermal-fitness scheduler for the HuddleCluster multi-node system."""

    def __init__(
        self,
        cooldown_sec: float = 10.0,
        prefer_alive: bool = True,
        circuit_breaker: Optional[Any] = None,
        rate_limiter: Optional[Any] = None,
        canary: Optional[Any] = None,
        max_affinity_entries: int = 10_000,
    ) -> None:
        """Args:"""
        self._cooldown        = cooldown_sec
        self._prefer_alive    = prefer_alive
        self._circuit_breaker = circuit_breaker
        self._rate_limiter    = rate_limiter
        self._canary          = canary
        self._max_affinity    = max(1, int(max_affinity_entries))

        self._lock = threading.RLock()
        self._heat: Dict[str, tuple] = {}
        self._affinity_map: OrderedDict[str, str] = OrderedDict()
        self._workload_count: Dict[str, int] = {}
        self._reports: deque = deque(maxlen=1000)

    
    

    def pick(
        self,
        nodes: List[Dict[str, Any]],
        affinity_key: Optional[str] = None,
        preferred_region: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        """Return the single best node dict from ``nodes`` for the next workload."""
        now = time.time()
        eligible = [n for n in nodes if n.get("status") not in ("dead", "leaving")]
        if not eligible:
            return None

        if self._circuit_breaker is not None:
            eligible = [
                n for n in eligible
                if not self._circuit_breaker.is_open(n["node_id"])
            ]
            if not eligible:
                return None

        if self._rate_limiter is not None:
            eligible = [
                n for n in eligible
                if not self._rate_limiter.is_rate_limited(n["node_id"])
            ]
            if not eligible:
                return None

        if self._canary is not None:
            eligible = self._canary.pick_pool(eligible)
            if not eligible:
                return None

        if preferred_region:
            target = preferred_region.strip().lower()
            regional = [
                n for n in eligible
                if str((n.get("metadata") or {}).get("region", ""))
                   .strip().lower() == target
            ]
            if regional:
                eligible = regional

        with self._lock:
            if affinity_key is not None:
                bound_id = self._affinity_map.get(affinity_key)
                if bound_id is not None:
                    bound = next((n for n in eligible if n["node_id"] == bound_id), None)
                    if bound is not None:
                        self._affinity_map.move_to_end(affinity_key)
                        logger.debug(
                            "Scheduler: affinity hit — '%s' → node '%s'",
                            affinity_key, bound_id,
                        )
                        return bound

            chosen = self._select(eligible, now)
            if chosen is None:
                return None

            node_id = chosen["node_id"]
            self._apply_heat(node_id, now)
            self._workload_count[node_id] = self._workload_count.get(node_id, 0) + 1
            if self._rate_limiter is not None:
                self._rate_limiter.consume(node_id)

            if affinity_key is not None:
                self._affinity_map[affinity_key] = node_id
                self._affinity_map.move_to_end(affinity_key)
                while len(self._affinity_map) > self._max_affinity:
                    self._affinity_map.popitem(last=False)

        logger.debug("Scheduler: selected node '%s' (heat applied)", node_id)
        return chosen

    def record_report(
        self,
        node_id: str,
        duration_ms: Optional[float] = None,
        success: bool = True,
    ) -> None:
        """
        Record a workload completion report from a client.  Used for future
        scoring signal (e.g. auto-scaling) and surfaced in scheduler_stats().
        """
        with self._lock:
            self._reports.append({
                "node_id": node_id,
                "duration_ms": duration_ms,
                "success": success,
                "ts": time.time(),
            })
            if len(self._reports) > 1000:
                self._reports = self._reports[-1000:]

    def scheduler_stats(self) -> Dict[str, Any]:
        """Return placement stats and heat map - useful for monitoring."""
        now = time.time()
        with self._lock:
            heat_snapshot = {
                nid: round(self._current_heat(nid, now), 4)
                for nid in self._heat
            }
            return {
                "cooldown_sec":    self._cooldown,
                "prefer_alive":    self._prefer_alive,
                "circuit_breaker": "enabled" if self._circuit_breaker is not None else "disabled",
                "rate_limiter":    "enabled" if self._rate_limiter    is not None else "disabled",
                "canary":          "enabled" if self._canary          is not None else "disabled",
                "heat":            heat_snapshot,
                "workload_count":  dict(self._workload_count),
                "affinity_bindings": len(self._affinity_map),
                "report_count":    len(self._reports),
            }

    
    
    def _current_heat(self, node_id: str, now: float) -> float:
        """
        Exponential decay: heat halves every ``cooldown_sec`` seconds.
        Formula: h * 0.5^((now - t) / cooldown_sec)
        """
        if node_id not in self._heat:
            return 0.0
        heat_val, last_t = self._heat[node_id]
        elapsed = now - last_t
        decayed = heat_val * (0.5 ** (elapsed / self._cooldown))
        return decayed

    def _apply_heat(self, node_id: str, now: float) -> None:
        """Increment heat by 1.0 on top of the decayed value."""
        current = self._current_heat(node_id, now)
        self._heat[node_id] = (current + 1.0, now)

    def _select(
        self, eligible: List[Dict[str, Any]], now: float
    ) -> Optional[Dict[str, Any]]:
        """Pick the node with the highest combined score: combined = fitness(node) / (1 + heat(node))"""
        def score(node: Dict[str, Any]) -> float:
            fit = _node_fitness(node, now)
            if fit < 0:
                return -1.0
            heat = self._current_heat(node["node_id"], now)
            return fit / (1.0 + heat)

        if self._prefer_alive:
            alive = [n for n in eligible if n.get("status") == "alive"]
            if alive:
                best = max(alive, key=score)
                if score(best) >= 0:
                    return best
            quarantined = [n for n in eligible if n.get("status") == "quarantined"]
            if quarantined:
                best = max(quarantined, key=score)
                return best if score(best) >= 0 else None
            return None
        else:
            best = max(eligible, key=score)
            return best if score(best) >= 0 else None