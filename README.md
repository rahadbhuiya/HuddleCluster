<p align="center">
  <img src="https://raw.githubusercontent.com/rahadbhuiya/HuddleCluster/main/assets/logo.svg" width="380" alt="HuddleCluster"/>
</p>

<p align="center">
  <a href="https://pypi.org/project/huddle-cluster/"><img src="https://img.shields.io/pypi/v/huddle-cluster?color=0e7a0e&label=PyPI" alt="PyPI version"/></a>
  <a href="https://pypi.org/project/huddle-cluster/"><img src="https://img.shields.io/pypi/pyversions/huddle-cluster?color=0e7a0e" alt="Python versions"/></a>
  <a href="https://rahadbhuiya.github.io/HuddleCluster/"><img src="https://img.shields.io/badge/website-live%20demo-0e7a0e" alt="Website and Live Demo"/></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-AGPL--3.0-blue" alt="AGPL-3.0 License"/></a>
  <a href="https://doi.org/10.5281/zenodo.20348019"><img src="https://img.shields.io/badge/DOI-10.5281%2Fzenodo.20348019-blue" alt="DOI"/></a>
  <a href="https://github.com/rahadbhuiya/HuddleCluster/actions"><img src="https://img.shields.io/github/actions/workflow/status/rahadbhuiya/HuddleCluster/ci.yml?label=tests" alt="CI"/></a>
</p>

<p align="center">
  <strong>Self-organizing load balancer and cluster orchestrator with adaptive thermal eviction.</strong><br>
  <a href="https://rahadbhuiya.github.io/HuddleCluster/">Interactive Simulation &amp; Architecture &rarr;</a>
</p>

---

HuddleCluster models server scheduling after emperor penguin huddle dynamics. Active servers operate in an inner ring; when a node's latency, error rate, or resource load spikes relative to the cluster median, it rotates to an outer ring to cool down with reduced or zero traffic. Once its metrics recover, it rotates back in.

This avoids static thresholds and manual weight tuning, keeping tail latency bounded when individual backends degrade.

---

## Install

```bash
pip install huddle-cluster
```

Optional extras: `fastapi`, `redis`, `grpc`, `kubernetes`, `simulation`.

---

## Single-instance usage

```python
from huddle_cluster import create_cluster
import requests

cluster = create_cluster([
    ("web-1", "10.0.0.1", 8080),
    ("web-2", "10.0.0.2", 8080),
    ("web-3", "10.0.0.3", 8080),
])
cluster.start()

with cluster.get_server_context() as server:
    response = requests.get(f"http://{server.host}:{server.port}/api")
```

Inspect cluster state:

```python
print(cluster.health_report())
```

```json
{
  "inner_servers": ["web-1", "web-3"],
  "outer_servers": ["web-2"],
  "fairness_score": 0.94,
  "rotation_count": 12,
  "requests_per_sec": 847.3,
  "cluster_health": "healthy"
}
```

---

## Anomaly demo

Run the local anomaly demo to observe thermal eviction under an injected 280ms+ latency spike:

```bash
python demos/reproducible_anomaly_demo.py
```

---

## Multi-node cluster

Each node runs an agent that reports heartbeats and thermal metrics to a coordinator (`MasterNode`):

```bash
# Start coordinator
huddle-cluster master start --port 7070

# Enroll nodes
huddle-cluster agent start --id web-01 --master http://master:7070 --port 8080

# List registered nodes
huddle-cluster nodes list
```

```
NODE ID                ADDRESS                STATUS       HB       LAST SEEN
-----------------------------------------------------------------------------
web-01                 10.0.0.1:8080          alive        142      0.8s ago
web-02                 10.0.0.2:8080          alive        139      1.1s ago
web-03                 10.0.0.3:8080          dead         41       34.2s ago
```

Query the scheduler for the next target node:

```bash
curl http://master:7070/v1/scheduler/next
```

```json
{ "ok": true, "node": { "node_id": "web-01", "address": "10.0.0.1", "port": 8080 } }
```

Built-in endpoints when the master is running:

- `http://master:7070/dashboard` - live cluster topology
- `http://master:7070/v1/metrics` - Prometheus scrape endpoint
- `http://master:7070/v1/docs` - OpenAPI / Swagger UI

---

## Core concepts

| Concept | Role |
|---|---|
| **Inner ring** | Active servers handling normal traffic |
| **Outer ring** | Servers resting after a high-load or high-latency interval |
| **Thermal score** | EMA of relative latency anomaly, CPU, memory, and error rate |
| **Rotation** | Overheated nodes move outward; cooled nodes return inward |
| **Relative anomaly** | Scored against the cluster median rather than hardcoded constants |

---

## Components

- **Core engine (`huddle_cluster_pkg/core.py`)**: dual-ring balancing, EMA anomaly scoring, adaptive thresholds, HTTP health checks, WebSocket draining, and UDP gossip.
- **Control plane (`cluster_master.py`, `cluster_agent.py`)**: node registry, heartbeats, RBAC, TLS/mTLS, state persistence, and Prometheus/OTLP observability.
- **Traffic & resilience**: circuit breaker, token-bucket rate limiter, canary traffic splitting, rolling updater, request hedging, and auto-remediation.
- **HA & discovery**: Raft-based leader election (`cluster_ha.py`), multi-region routing, Redis shared state, Kubernetes Watch discovery, and Helm charts.
- **Experimental / simulation**: WAN latency simulator (`wan_simulator.py`), hardware/GPU sensor hooks (`hardware_sensors.py`), and an XDP/eBPF userspace control interface (`ebpf_controller.py`, `ebpf/huddle_xdp.bpf.c`).

---

## Benchmarks

Under injected server degradation, P95 latency stays under **86 ms** compared to **5,027 ms** with round-robin. See the paper and `benchmarks/` for methodology and scripts.

---

## Documentation

| Resource | Location |
|---|---|
| Interactive demo | [`rahadbhuiya.github.io/HuddleCluster`](https://rahadbhuiya.github.io/HuddleCluster/) |
| Single-instance guide | [`USAGE.md`](USAGE.md) |
| Cluster architecture | [`docs/CLUSTER.md`](docs/CLUSTER.md) |
| Research paper | [`docs/HuddleCluster.pdf`](docs/HuddleCluster.pdf) / [Zenodo](https://doi.org/10.5281/zenodo.20348019) |

---

## Citation

```
Bhuiya, R. (2025). HuddleCluster: A Penguin-Inspired Self-Organizing Load Balancer
with Adaptive Thermal Eviction. https://github.com/rahadbhuiya/HuddleCluster
```

```
Bhuiya, Rahad (2026). HuddleCluster. Zenodo. https://doi.org/10.5281/zenodo.20348019
```

---

## License

Licensed under the **GNU Affero General Public License v3.0 (AGPL-3.0-or-later)**. See [LICENSE](LICENSE) for details.

Contact: [rahadbhuiya2021@gmail.com](mailto:rahadbhuiya2021@gmail.com)
