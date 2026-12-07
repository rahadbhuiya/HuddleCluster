"""
Thermal-aware gRPC channel routing wrapper.
"""

from __future__ import annotations

import logging
import time
from contextlib import contextmanager
from typing import TYPE_CHECKING, Generator, Optional

if TYPE_CHECKING:
    import grpc

log = logging.getLogger("huddle.grpc")


class GrpcCluster:
    """A HuddleCluster wrapper that manages gRPC channels alongside server routing."""

    def __init__(
        self,
        cluster,
        channel_options:  Optional[list] = None,
        credentials=None,
        connect_timeout:  float = 5.0,
    ) -> None:
        try:
            import grpc  # noqa: F401
        except ImportError:
            raise ImportError(
                "grpcio package is required for GrpcCluster. "
                "Install it with: pip install grpcio"
            )

        self._cluster         = cluster
        self._channel_options = channel_options or []
        self._credentials     = credentials
        self._connect_timeout = connect_timeout
        self._channels: dict  = {}
        self._lock            = __import__("threading").Lock()

    
    

    def start(self, rotation_interval_sec: float = 1.0) -> None:
        """Start the cluster and pre-create gRPC channels for all servers."""
        self._cluster.start(rotation_interval_sec=rotation_interval_sec)
        for server in self._cluster.all_servers():
            self._ensure_channel(server)
        log.info(
            f"GrpcCluster started with {len(self._channels)} channels"
        )

    def stop(self, timeout: float = 5.0) -> None:
        """Stop the cluster and close all gRPC channels."""
        self._cluster.stop(timeout=timeout)
        self._close_all_channels()
        log.info("GrpcCluster stopped")

    
    

    @contextmanager
    def get_channel(
        self, affinity_key: Optional[str] = None
    ) -> "Generator":
        """Context manager: pick a server and yield its gRPC channel."""
        server = self._cluster.get_server(affinity_key=affinity_key)
        if server is None:
            raise RuntimeError("No servers available in the gRPC cluster.")

        channel = self._ensure_channel(server)
        t0 = time.perf_counter()
        try:
            yield channel
            elapsed_ms = (time.perf_counter() - t0) * 1000
            self._cluster.record_latency(server, elapsed_ms)
        except Exception:
            elapsed_ms = (time.perf_counter() - t0) * 1000
            self._cluster.record_latency(server, elapsed_ms)
            server.metrics.error_rate = min(
                1.0, server.metrics.error_rate * 0.9 + 0.1
            )
            if server.metrics.error_rate > 0.5:
                server.metrics.is_healthy = False
                self._close_channel(server.id)
            raise

    def channel_for(self, server) -> "grpc.Channel":
        """Return the gRPC channel for a specific server."""
        return self._ensure_channel(server)

    def get_server(self, affinity_key: Optional[str] = None):
        """Delegate to the underlying HuddleCluster.get_server()."""
        return self._cluster.get_server(affinity_key=affinity_key)

    
    def _ensure_channel(self, server) -> "grpc.Channel":
        """Return existing channel or create a new one for the server."""
        import grpc

        with self._lock:
            channel = self._channels.get(server.id)
            if channel is not None:
                return channel

            target = f"{server.host}:{server.port}"
            if self._credentials is not None:
                channel = grpc.secure_channel(
                    target, self._credentials, options=self._channel_options
                )
            else:
                channel = grpc.insecure_channel(
                    target, options=self._channel_options
                )

            self._channels[server.id] = channel
            log.debug(f"GrpcCluster: created channel for {server.id!r} ({target})")
            return channel

    def _close_channel(self, server_id: str) -> None:
        """Close and remove one channel."""
        with self._lock:
            channel = self._channels.pop(server_id, None)
        if channel is not None:
            try:
                channel.close()
                log.debug(f"GrpcCluster: closed channel for {server_id!r}")
            except Exception as exc:
                log.warning(f"GrpcCluster: error closing channel {server_id!r}: {exc}")

    def _close_all_channels(self) -> None:
        with self._lock:
            ids = list(self._channels.keys())
        for sid in ids:
            self._close_channel(sid)

    
    

    def all_servers(self):
        return self._cluster.all_servers()

    def inner_servers(self):
        return self._cluster.inner_servers()

    def outer_servers(self):
        return self._cluster.outer_servers()

    def health_report(self) -> dict:
        report = self._cluster.health_report()
        with self._lock:
            report["grpc_channels"] = {
                sid: str(ch) for sid, ch in self._channels.items()
            }
            report["grpc_channel_count"] = len(self._channels)
        return report

    def prometheus_metrics(self) -> str:
        base = self._cluster.prometheus_metrics()
        with self._lock:
            count = len(self._channels)
        return (
            base
            + "# HELP huddle_grpc_channels_total Open gRPC channels\n"
            + "# TYPE huddle_grpc_channels_total gauge\n"
            + f"huddle_grpc_channels_total {count}\n"
        )

    
    

    def __getattr__(self, name: str):
        """Proxy any unknown attribute to the underlying HuddleCluster."""
        return getattr(self._cluster, name)


def create_grpc_cluster(
    servers,
    channel_options:  Optional[list] = None,
    credentials=None,
    connect_timeout:  float = 5.0,
    **cluster_kwargs,
) -> GrpcCluster:
    """Convenience factory for a thermal-aware gRPC cluster."""
    from huddle_cluster import create_cluster as _create_cluster

    underlying = _create_cluster(servers, **cluster_kwargs)
    return GrpcCluster(
        cluster=underlying,
        channel_options=channel_options,
        credentials=credentials,
        connect_timeout=connect_timeout,
    )