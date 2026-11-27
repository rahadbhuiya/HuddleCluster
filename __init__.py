"""HuddleCluster - Penguin-inspired Self-Organizing Server Load Balancer"""

try:
    from .huddle_cluster import (
        __version__,
        __author__,
        __license__,
        HuddleCluster,
        Server,
        ServerMetrics,
        RotationEvent,
        AlertEvent,
        TrafficRamp,
        Position,
        EvictionReason,
        RetryExhaustedError,
        AdaptiveThresholdController,
        GossipAgent,
        create_cluster,
    )
except ImportError:
    from huddle_cluster import (
        __version__,
        __author__,
        __license__,
        HuddleCluster,
        Server,
        ServerMetrics,
        RotationEvent,
        AlertEvent,
        TrafficRamp,
        Position,
        EvictionReason,
        RetryExhaustedError,
        AdaptiveThresholdController,
        GossipAgent,
        create_cluster,
    )

__all__ = [
    "__version__",
    "HuddleCluster",
    "Server",
    "ServerMetrics",
    "RotationEvent",
    "AlertEvent",
    "TrafficRamp",
    "Position",
    "EvictionReason",
    "RetryExhaustedError",
    "AdaptiveThresholdController",
    "GossipAgent",
    "create_cluster",
]