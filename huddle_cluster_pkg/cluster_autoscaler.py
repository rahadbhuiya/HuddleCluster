"""
Load-signal autoscaler emitting scale-up and scale-down recommendations via callbacks.
"""

from __future__ import annotations

import logging
import threading
import time
from typing import Any, Callable, Dict, List, Optional

logger = logging.getLogger(__name__)


SCALE_UP   = "scale_up"
SCALE_DOWN = "scale_down"
SCALE_NONE = "none"


class ScaleEvent:
    """Record of a single scaling action."""

    def __init__(
        self,
        direction: str,
        reason: str,
        alive_nodes: int,
        recommended_delta: int,
        ts: float,
    ) -> None:
        self.direction       = direction
        self.reason          = reason
        self.alive_nodes     = alive_nodes
        self.recommended_delta = recommended_delta
        self.ts              = ts

    def to_dict(self) -> Dict[str, Any]:
        return {
            "direction":        self.direction,
            "reason":           self.reason,
            "alive_nodes":      self.alive_nodes,
            "recommended_delta": self.recommended_delta,
            "timestamp":        round(self.ts, 3),
        }


class ClusterAutoScaler:
    """Load-signal-based auto-scaling advisor for HuddleCluster."""

    def __init__(
        self,
        min_nodes: int = 1,
        max_nodes: int = 10,
        scale_up_heat_threshold: float = 0.7,
        scale_down_heat_threshold: float = 0.2,
        scale_up_cooldown_sec: float = 120.0,
        scale_down_cooldown_sec: float = 300.0,
        check_interval_sec: float = 30.0,
        scale_up_step: int = 1,
        scale_down_step: int = 1,
        on_scale_up: Optional[Callable[[int], None]] = None,
        on_scale_down: Optional[Callable[[int], None]] = None,
    ) -> None:
        """Args:"""
        if min_nodes < 1:
            raise ValueError("min_nodes must be >= 1")
        if max_nodes < min_nodes:
            raise ValueError("max_nodes must be >= min_nodes")
        if not (0.0 < scale_up_heat_threshold <= 1.0):
            raise ValueError("scale_up_heat_threshold must be in (0, 1]")
        if not (0.0 <= scale_down_heat_threshold < scale_up_heat_threshold):
            raise ValueError(
                "scale_down_heat_threshold must be in [0, scale_up_heat_threshold)"
            )

        self.min_nodes                 = min_nodes
        self.max_nodes                 = max_nodes
        self.scale_up_heat_threshold   = scale_up_heat_threshold
        self.scale_down_heat_threshold = scale_down_heat_threshold
        self.scale_up_cooldown_sec     = scale_up_cooldown_sec
        self.scale_down_cooldown_sec   = scale_down_cooldown_sec
        if not isinstance(check_interval_sec, (int, float)) or check_interval_sec <= 0:
            raise ValueError("check_interval_sec must be > 0")
        if scale_up_step < 1 or scale_down_step < 1:
            raise ValueError("scale_up_step and scale_down_step must be >= 1")
        self.check_interval_sec        = check_interval_sec
        self.scale_up_step             = scale_up_step
        self.scale_down_step           = scale_down_step

        self._on_scale_up   = on_scale_up
        self._on_scale_down = on_scale_down

        self._lock                     = threading.RLock()
        self._last_scale_up_ts:  float = 0.0
        self._last_scale_down_ts: float = 0.0
        self._last_decision:      str  = SCALE_NONE
        self._last_reason:        str  = ""
        self._history: List[ScaleEvent] = []

        self._thread:  Optional[threading.Thread] = None
        self._running: bool = False

    
    

    def start(self, master: Any) -> None:
        """Start the background evaluation loop.  Called by MasterNode."""
        self._master  = master
        self._running = True
        self._thread  = threading.Thread(
            target=self._loop,
            name="autoscaler",
            daemon=True,
        )
        self._thread.start()
        logger.info(
            "AutoScaler started (min=%d max=%d interval=%.0fs)",
            self.min_nodes, self.max_nodes, self.check_interval_sec,
        )

    def stop(self) -> None:
        """Stop the evaluation loop."""
        self._running = False
        if self._thread:
            self._thread.join(timeout=5)

    
    

    def evaluate(
        self,
        alive_nodes: int,
        avg_heat: Optional[float] = None,
    ) -> str:
        """Run one evaluation cycle and return SCALE_UP / SCALE_DOWN / SCALE_NONE."""
        now = time.time()
        decision = SCALE_NONE
        reason   = ""

        if alive_nodes < self.min_nodes:
            decision = SCALE_UP
            reason   = f"alive_nodes ({alive_nodes}) < min_nodes ({self.min_nodes})"

        elif (avg_heat is not None
              and avg_heat > self.scale_up_heat_threshold
              and alive_nodes < self.max_nodes):
            decision = SCALE_UP
            reason   = (
                f"avg_heat ({avg_heat:.2f}) > threshold ({self.scale_up_heat_threshold})"
            )

        elif alive_nodes > self.max_nodes:
            decision = SCALE_DOWN
            reason   = f"alive_nodes ({alive_nodes}) > max_nodes ({self.max_nodes})"

        elif (avg_heat is not None
              and avg_heat < self.scale_down_heat_threshold
              and alive_nodes > self.min_nodes):
            decision = SCALE_DOWN
            reason   = (
                f"avg_heat ({avg_heat:.2f}) < threshold ({self.scale_down_heat_threshold})"
            )

        raw_decision, raw_reason = decision, reason

        if decision == SCALE_UP:
            if now - self._last_scale_up_ts < self.scale_up_cooldown_sec:
                wait = self.scale_up_cooldown_sec - (now - self._last_scale_up_ts)
                logger.debug("Scale-up suppressed by cooldown (%.0fs remaining)", wait)
                decision = SCALE_NONE
                reason   = ""

        elif decision == SCALE_DOWN:
            if now - self._last_scale_down_ts < self.scale_down_cooldown_sec:
                wait = self.scale_down_cooldown_sec - (now - self._last_scale_down_ts)
                logger.debug("Scale-down suppressed by cooldown (%.0fs remaining)", wait)
                decision = SCALE_NONE
                reason   = ""

        if decision == SCALE_UP:
            delta = self.scale_up_step
            self._record(SCALE_UP, reason, alive_nodes, delta, now)
            logger.info("Scale-up recommended: +%d node(s) — %s", delta, reason)
            if self._on_scale_up:
                try:
                    self._on_scale_up(delta)
                except Exception:
                    logger.exception("on_scale_up callback raised")

        elif decision == SCALE_DOWN:
            delta = self.scale_down_step
            self._record(SCALE_DOWN, reason, alive_nodes, -delta, now)
            logger.info("Scale-down recommended: -%d node(s) — %s", delta, reason)
            if self._on_scale_down:
                try:
                    self._on_scale_down(delta)
                except Exception:
                    logger.exception("on_scale_down callback raised")

        with self._lock:
            self._last_decision = raw_decision
            self._last_reason   = raw_reason

        return decision

    def status(self) -> Dict[str, Any]:
        """Return current autoscaler state for monitoring / REST endpoint."""
        with self._lock:
            return {
                "min_nodes":                 self.min_nodes,
                "max_nodes":                 self.max_nodes,
                "scale_up_heat_threshold":   self.scale_up_heat_threshold,
                "scale_down_heat_threshold": self.scale_down_heat_threshold,
                "scale_up_cooldown_sec":     self.scale_up_cooldown_sec,
                "scale_down_cooldown_sec":   self.scale_down_cooldown_sec,
                "check_interval_sec":        self.check_interval_sec,
                "last_decision":             self._last_decision,
                "last_reason":               self._last_reason,
                "last_scale_up_ts":          round(self._last_scale_up_ts, 3),
                "last_scale_down_ts":        round(self._last_scale_down_ts, 3),
                "scale_event_count":         len(self._history),
                "history":                   [e.to_dict() for e in self._history[-10:]],
            }

    
    

    def _record(
        self, direction: str, reason: str,
        alive: int, delta: int, now: float,
    ) -> None:
        event = ScaleEvent(direction, reason, alive, delta, now)
        with self._lock:
            self._history.append(event)
            if len(self._history) > 200:
                self._history = self._history[-200:]
            if direction == SCALE_UP:
                self._last_scale_up_ts   = now
            else:
                self._last_scale_down_ts = now

    def _loop(self) -> None:
        while self._running:
            time.sleep(self.check_interval_sec)
            if not self._running:
                break
            try:
                self._tick()
            except Exception:
                logger.exception("AutoScaler tick raised")

    def _tick(self) -> None:
        """One evaluation cycle - gather signals then call evaluate()."""
        nodes = self._master.nodes()
        alive_nodes = sum(
            1 for n in nodes
            if (n.get("status") if isinstance(n, dict) else getattr(n, "status", None)) == "alive"
        )

        avg_heat: Optional[float] = None
        scheduler = getattr(self._master, "_scheduler", None)
        if scheduler is not None:
            try:
                stats = scheduler.scheduler_stats()
                heat_vals = list(stats.get("heat", {}).values())
                if heat_vals:
                    avg_heat = sum(heat_vals) / len(heat_vals)
            except Exception:
                logger.exception("AutoScaler could not read scheduler stats")

        self.evaluate(alive_nodes=alive_nodes, avg_heat=avg_heat)