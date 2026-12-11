"""
Weight-based canary traffic splitting between stable and canary node pools.
"""

from __future__ import annotations

import logging
import math
import random
import threading
import time
from typing import Any, Callable, Dict, List, Optional, Set

logger = logging.getLogger(__name__)

PHASE_IDLE      = "idle"
PHASE_ACTIVE    = "active"
PHASE_PROMOTED  = "promoted"
PHASE_ABORTED   = "aborted"


class CanaryEvent:
    """Record of a single phase transition."""

    def __init__(self, action: str, weight: float, note: str = "") -> None:
        self.action = action
        self.weight = weight
        self.note   = note
        self.ts     = time.time()

    def to_dict(self) -> Dict[str, Any]:
        return {
            "action": self.action,
            "weight": self.weight,
            "note":   self.note,
            "ts":     round(self.ts, 3),
        }


class ClusterCanaryDeployment:
    """Canary deployment manager for HuddleCluster."""

    def __init__(
        self,
        stable_tag: str = "stable",
        canary_tag: str = "canary",
        weight_steps: Optional[List[float]] = None,
        on_promote: Optional[Callable[[], None]] = None,
        on_abort: Optional[Callable[[], None]] = None,
        on_weight_change: Optional[Callable[[float], None]] = None,
    ) -> None:
        """Args:"""
        self.stable_tag   = stable_tag
        self.canary_tag   = canary_tag
        self.weight_steps = list(weight_steps or [5, 25, 50, 100])

        self._on_promote       = on_promote
        self._on_abort         = on_abort
        self._on_weight_change = on_weight_change

        self._lock     = threading.RLock()
        self._phase    = PHASE_IDLE
        self._weight: float = 0.0
        self._step_idx: int = 0
        self._history: List[CanaryEvent] = []

        self._canary_ids: Set[str] = set()
        self._master: Optional[Any] = None

    
    

    def attach(self, master: Any) -> None:
        self._master = master
        logger.info("ClusterCanaryDeployment attached (steps=%s)", self.weight_steps)

    def stop(self) -> None:
        pass

    
    

    def start(self, weight: Optional[float] = None) -> bool:
        """
        Begin a canary deployment at the given weight (or first step).
        Returns False if a deployment is already active.
        """
        with self._lock:
            if self._phase == PHASE_ACTIVE:
                return False
            initial = weight if weight is not None else self.weight_steps[0]
            if not isinstance(initial, (int, float)) or isinstance(initial, bool) or not math.isfinite(initial):
                raise ValueError(f"weight must be a finite number, got {initial!r}")
            self._phase    = PHASE_ACTIVE
            self._step_idx = 0
            self._weight   = float(max(0.0, min(100.0, initial)))
            self._record("start", self._weight, f"initial weight {self._weight:.0f}%")
        logger.info("CanaryDeployment started at %.0f%%", self._weight)
        self._fire_weight_change(self._weight)
        return True

    def advance(self) -> bool:
        """
        Step weight up to the next level.  Returns False if idle/promoted/aborted.
        """
        with self._lock:
            if self._phase != PHASE_ACTIVE:
                return False
            next_steps = [s for s in self.weight_steps if s > self._weight]
            if not next_steps:
                return False
            self._weight   = float(next_steps[0])
            self._step_idx += 1
            self._record("advance", self._weight, f"stepped to {self._weight:.0f}%")
        logger.info("CanaryDeployment advanced to %.0f%%", self._weight)
        self._fire_weight_change(self._weight)
        return True

    def set_weight(self, weight: float) -> bool:
        """Directly set any weight 0–100.  Returns False if not active."""
        if not isinstance(weight, (int, float)) or isinstance(weight, bool) or not math.isfinite(weight):
            raise ValueError(f"weight must be a finite number, got {weight!r}")
        with self._lock:
            if self._phase != PHASE_ACTIVE:
                return False
            self._weight = float(max(0.0, min(100.0, weight)))
            self._record("set_weight", self._weight, f"manual set to {self._weight:.0f}%")
        logger.info("CanaryDeployment weight set to %.0f%%", self._weight)
        self._fire_weight_change(self._weight)
        return True

    def promote(self) -> bool:
        """
        Graduate canary nodes to stable and end the deployment.
        Returns False if not active.
        """
        with self._lock:
            if self._phase != PHASE_ACTIVE:
                return False
            self._phase  = PHASE_PROMOTED
            self._weight = 100.0
            self._record("promote", 100.0, "canary promoted to stable")
        logger.info("CanaryDeployment promoted — canary is now stable")
        if self._on_promote:
            try:
                self._on_promote()
            except Exception:
                logger.exception("on_promote callback raised")
        return True

    def abort(self) -> bool:
        """
        Return all traffic to stable nodes immediately.
        Returns False if not active.
        """
        with self._lock:
            if self._phase != PHASE_ACTIVE:
                return False
            self._phase  = PHASE_ABORTED
            self._weight = 0.0
            self._record("abort", 0.0, "deployment aborted — 100% stable")
        logger.warning("CanaryDeployment ABORTED — all traffic to stable")
        if self._on_abort:
            try:
                self._on_abort()
            except Exception:
                logger.exception("on_abort callback raised")
        return True

    def announce_canary(self, node_id: str) -> None:
        """Runtime-tag a node as canary (alternative to metadata)."""
        with self._lock:
            self._canary_ids.add(node_id)
        logger.debug("CanaryDeployment: '%s' announced as canary", node_id)

    def remove_canary(self, node_id: str) -> bool:
        """Remove a node from the runtime canary set."""
        with self._lock:
            if node_id in self._canary_ids:
                self._canary_ids.discard(node_id)
                return True
        return False

    def status(self) -> Dict[str, Any]:
        """Full deployment state for monitoring / REST."""
        with self._lock:
            phase  = self._phase
            weight = self._weight
            history = [e.to_dict() for e in self._history[-20:]]
            canary_ids = sorted(self._canary_ids)

        canary_nodes, stable_nodes = self._pool_sizes()
        return {
            "phase":            phase,
            "weight_pct":       weight,
            "weight_steps":     self.weight_steps,
            "canary_tag":       self.canary_tag,
            "canary_nodes":     canary_nodes,
            "stable_nodes":     stable_nodes,
            "announced_canary": canary_ids,
            "history":          history,
        }

    
    

    def pick_pool(
        self,
        nodes: List[Dict[str, Any]],
    ) -> List[Dict[str, Any]]:
        """Given a list of eligible nodes, return the pool the scheduler should draw from this call: canary pool or stable pool, chosen probabilistically based on the current weight."""
        with self._lock:
            phase  = self._phase
            weight = self._weight
            canary_ids = set(self._canary_ids)

        if phase in (PHASE_IDLE, PHASE_PROMOTED):
            return nodes

        canary = [
            n for n in nodes
            if self._is_canary(n, canary_ids)
        ]
        stable = [
            n for n in nodes
            if not self._is_canary(n, canary_ids)
        ]

        if phase == PHASE_ABORTED:
            return stable or nodes

        if not canary:
            return stable or nodes
        if not stable:
            return canary

        if random.uniform(0, 100) < weight:
            return canary
        return stable

    
    

    def _is_canary(
        self, node: Dict[str, Any], canary_ids: Set[str]
    ) -> bool:
        if node["node_id"] in canary_ids:
            return True
        meta = node.get("metadata") or {}
        val  = str(meta.get(self.canary_tag, "")).strip().lower()
        return val in ("true", "1", "yes")

    def _pool_sizes(self):
        if self._master is None:
            return 0, 0
        with self._lock:
            canary_ids = set(self._canary_ids)
        nodes   = [n for n in self._master.nodes() if n["status"] == "alive"]
        canary  = sum(1 for n in nodes if self._is_canary(n, canary_ids))
        stable  = len(nodes) - canary
        return canary, stable

    def _record(self, action: str, weight: float, note: str = "") -> None:
        self._history.append(CanaryEvent(action, weight, note))
        if len(self._history) > 100:
            self._history = self._history[-100:]

    def _fire_weight_change(self, weight: float) -> None:
        if self._on_weight_change:
            try:
                self._on_weight_change(weight)
            except Exception:
                logger.exception("on_weight_change callback raised")