# Zeta in Grafana

A dashboard of what Zeta reports: its metrics, the traces of requests, and its
logs. It comes with a cluster of three nodes under a light load to look at.

```mermaid
flowchart LR
  Z[Zeta nodes] -- metrics --> P[Prometheus]
  Z -- traces --> T[Tempo]
  Z -- logs --> A[Alloy] --> L[Loki]
  P & T & L --> G[Grafana]
```

## Try it

This needs Docker, for example from OrbStack. The first start builds Zeta, which
takes some minutes. Run from the root of the repository:

```bash
docker compose -f deploy/observability/compose.yaml --profile demo up -d --build
```

Then open <http://localhost:3000>. The load changes every two minutes and ends
after two hours; the same command with `--force-recreate` starts over.

The numbers on top that say whether Zeta is well are green while it is; one
without an answer from any node shows none. **Node** at the top limits the charts
and logs to some nodes, though not the traces, and **Percentile** chooses the one
that latencies split by operation, stage or disk show.

To see a node fail and come back:

```bash
docker pause zeta-observability-zeta2-1
```

```bash
docker unpause zeta-observability-zeta2-1
```

To stop everything:

```bash
docker compose -f deploy/observability/compose.yaml --profile demo down
```

All data is in memory and gone after that. Grafana asks for no login, so it
listens on this machine only.

## With a cluster of your own

- **Metrics**: list the admin address of each node in `prometheus.yml`, and
  leave out `--profile demo`.
- **Traces**: publish port 4318 of `tempo`, and start the nodes with
  `--trace-collector` and its address.
- **Logs**: `config.alloy` reads the logs of containers labelled `zeta=node`.
  Elsewhere, send the nodes' stderr to Loki with the labels `job="zeta"`,
  `instance` (the same as in Prometheus) and `level`.

In a Grafana that you have, import `grafana/dashboards/zeta.json`. It expects
data sources with the uids `prometheus`, `tempo` and `loki`. The links between
logs and traces are settings of those: copy them from
`grafana/provisioning/datasources/zeta.yaml`.

## Change the dashboard

`dashboard.py` writes it. Change that, run it, and commit both files; Grafana
shows the change within seconds:

```bash
python3 deploy/observability/dashboard.py
```

What each metric means is in [docs/cluster.md](../../docs/cluster.md#metrics).
