"""
Extension package for HuddleCluster multi-node coordination, scheduling,
high availability, and observability.
"""

from huddle_cluster_pkg.cluster_master            import MasterNode, NodeRecord
from huddle_cluster_pkg.cluster_agent             import AgentNode
from huddle_cluster_pkg.cluster_scheduler         import ClusterScheduler
from huddle_cluster_pkg.cluster_autoscaler        import ClusterAutoScaler
from huddle_cluster_pkg.cluster_rolling_updater   import ClusterRollingUpdater
from huddle_cluster_pkg.cluster_service_discovery import ServiceDiscovery
from huddle_cluster_pkg.cluster_ha                import (
    ClusterHA,
    FOLLOWER,
    CANDIDATE,
    LEADER,
    PARTITION_HEALTHY,
    PARTITION_MAJORITY_ACTIVE,
    PARTITION_ISOLATED_MINORITY,
    PARTITION_HEALING,
)
from huddle_cluster_pkg.cluster_multi_region      import MultiRegionManager
from huddle_cluster_pkg.cluster_circuit_breaker   import ClusterCircuitBreaker
from huddle_cluster_pkg.cluster_rate_limiter        import ClusterRateLimiter
from huddle_cluster_pkg.cluster_canary_deployment   import ClusterCanaryDeployment
from huddle_cluster_pkg.cluster_observability       import ClusterObservability
from huddle_cluster_pkg.cluster_webhooks            import ClusterWebhooks
from huddle_cluster_pkg.ebpf_controller             import EBPFDataPlane
from huddle_cluster_pkg.cluster_remediator          import (
    ClusterRemediator,
    RemediationPolicy,
    RemediationActionType,
    RemediationTrigger,
    RemediationState,
)
from huddle_cluster_pkg.hardware_sensors            import (
    HardwareTelemetryManager,
    HardwareSensorReader,
    HardwareTelemetry,
    GPUSensorReader,
    _GPUDeviceStats,
)
from huddle_cluster_pkg.wan_simulator               import (
    WanLatencySimulator,
    LatencyProfile,
    TransmissionReport,
    WanPacketLossException,
    WanConnectionTimeoutException,
    WanDataCorruptedException,
    PRESET_LOCAL_LAN,
    PRESET_INTRA_REGION,
    PRESET_TRANSATLANTIC,
    PRESET_TRANSPACIFIC,
    PRESET_CROSS_CONTINENT,
    PRESET_DEGRADED_WAN,
    PRESET_HIGH_LOSS,
)

from huddle_cluster_pkg.auth import (
    JWTManager,
    TokenClaims,
    JWTAuthError,
    JWTExpiredError,
    JWTInvalidSignatureError,
    JWTFormatError,
    JWTInvalidClaimsError,
)

from huddle_cluster_pkg.cluster_plugin import (
    HuddlePlugin,
    PluginRegistry,
    WebhookAlertPlugin,
)

from huddle_cluster_pkg.geo_routing import (
    GeoRouter,
    GeoPolicy,
    GeoCoordinates,
    UpstreamEndpoint,
)

from huddle_cluster_pkg.cluster_topology import (
    ClusterTopologyGraph,
    TopologyNode,
    TopologyLink,
)

__version__ = "4.29.0"

__all__ = [
    "__version__",
    "MasterNode", "NodeRecord", "AgentNode",
    "ClusterScheduler", "ClusterAutoScaler",
    "ClusterRollingUpdater", "ServiceDiscovery", "ClusterHA",
    "MultiRegionManager", "ClusterCircuitBreaker",
    "ClusterRateLimiter", "ClusterCanaryDeployment",
    "ClusterObservability", "ClusterWebhooks",
    "EBPFDataPlane",
    "ClusterRemediator", "RemediationPolicy",
    "RemediationActionType", "RemediationTrigger",
    "RemediationState",
    "HardwareTelemetryManager", "HardwareSensorReader",
    "HardwareTelemetry", "GPUSensorReader", "_GPUDeviceStats",
    "WanLatencySimulator", "LatencyProfile", "TransmissionReport",
    "WanPacketLossException", "WanConnectionTimeoutException", "WanDataCorruptedException",
    "PRESET_LOCAL_LAN", "PRESET_INTRA_REGION", "PRESET_TRANSATLANTIC",
    "PRESET_TRANSPACIFIC", "PRESET_CROSS_CONTINENT", "PRESET_DEGRADED_WAN", "PRESET_HIGH_LOSS",
    "PARTITION_HEALTHY", "PARTITION_MAJORITY_ACTIVE", "PARTITION_ISOLATED_MINORITY", "PARTITION_HEALING",
    "JWTManager", "TokenClaims", "JWTAuthError", "JWTExpiredError",
    "JWTInvalidSignatureError", "JWTFormatError", "JWTInvalidClaimsError",
    "HuddlePlugin", "PluginRegistry", "WebhookAlertPlugin",
    "GeoRouter", "GeoPolicy", "GeoCoordinates", "UpstreamEndpoint",
    "ClusterTopologyGraph", "TopologyNode", "TopologyLink",
]