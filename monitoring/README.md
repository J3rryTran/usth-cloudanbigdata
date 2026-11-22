# Monitoring

The project requires CPU, memory, disk I/O and network measurements for every run (sections 2, 5.1 and 5.2 of the brief). Three pieces provide them.

| Piece | Runs on | Measures |
| --- | --- | --- |
| [node_exporter](compose-node-exporter.yaml) | node332, worker-1, worker-2 | CPU time by mode (user, system, iowait, steal), memory, disk bytes/ops/busy time, network bytes per interface |
| [Prometheus](prometheus.sh) | the laptop hosting the worker VMs | Scrapes every node each second and keeps 60 days of data |
| [runmetrics.py](runmetrics.py) | the laptop | Turns one run into a JSON record: node totals, averages and peaks over the run window, plus Spark event log metrics |

Prometheus runs outside the cluster so it does not take CPU or memory from the nodes being measured. node_exporter runs outside `usthcluster.slice` with a 64 MiB and 0.25 CPU cap.

## Start

On **each cluster node**, from the repository root (the exporter binds to `NODE_TS_IP`, or to `MASTER_TS_IP` on the master):

```bash
docker compose --env-file hdfs/.env -f monitoring/compose-node-exporter.yaml up -d
curl -s http://<node-tailscale-ip>:9100/metrics | grep -c '^node_'
```

On the **laptop** (no root needed; Prometheus runs as a `systemd --user` unit, data in `~/usth-data/prometheus`):

```bash
bash monitoring/prometheus.sh start     # also: stop, restart, status, logs
```

The Prometheus UI is at <http://127.0.0.1:9090>. Under *Status → Targets*, all three `node` targets must be `UP`.

## Collect one run

```bash
python3 monitoring/runmetrics.py --app-id <spark-app-id> --pad 2 \
  --timeseries results/<run>-ts.csv -o results/<run>.json
```

The run window comes from the application start and end events in the Spark event log. `--start/--end` measure an arbitrary window instead, for example an `hdfs dfs -put`. The JSON contains:

| Section | Fields | Brief requirement |
| --- | --- | --- |
| `spark.duration_s`, `spark.stages[].wall_s` | Application and stage wall-clock time | Execution time |
| `spark.totals.executor_cpu_s`, `node.nodes.*.cpu_*` | Executor CPU time; per-node busy, iowait and steal seconds and utilisation | CPU utilisation and consumption, compression CPU overhead |
| `node.nodes.*.mem_used_*` | Average and peak used memory (`MemTotal − MemAvailable`) | Memory usage |
| `spark.totals.input_bytes/output_bytes`, `node.nodes.*.disk_*` | HDFS bytes read and written by tasks; device bytes, ops, throughput and busy % | Disk I/O volume and throughput |
| `spark.totals.shuffle_*` | Shuffle bytes written, remote and local bytes read, write time, fetch wait, spill | Shuffle volume and shuffle time |
| `spark.shuffle_stages_wall_s` | Wall time of stages that write or read shuffle data | Shuffle execution time |
| `node.nodes.*.net_ts_*`, `net_phy_*` | Bytes and throughput on `tailscale0` (application payload) and on the NIC (WireGuard-encapsulated) | Network volume and throughput |
| `spark.config` | Codec and compression flags in effect | Provenance of each run |

The CSV holds 1-second series of CPU %, iowait %, steal %, memory, and disk and network rates per node, for timeline plots of a run.

## Interpretation notes

- **Cluster traffic uses Tailscale.** Count application traffic on `tailscale0`. The NIC counters add WireGuard overhead and also carry traffic that does not go through Tailscale.
- **The two worker VMs share one laptop.** Traffic between them crosses the local bridge directly at about 1 ms. Traffic to node332 goes through a DERP relay at about 110 ms. `cpu_steal` shows when the host is contended.
- **The driver's node does extra work.** In client mode, that node's CPU and network include driver work. Submit every run from the same place.
- **Spark 4 compresses its event logs with zstd and enables `spark.rdd.compress` by default.** Set every compression flag explicitly in experiments so that only the variable under study changes.
- **Clocks.** The VMs are NTP-synchronised (checked with `timedatectl`). The run window is taken from the driver's clock and applied to Prometheus data, so the driver host must also be synchronised.
