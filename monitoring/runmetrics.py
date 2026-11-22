#!/usr/bin/env python3
"""Collect the measurements of one experiment run.

Two sources are combined:

* Prometheus (node_exporter on every node): CPU time by mode, memory, disk I/O
  and network traffic over the run's time window.
* The Spark event log in HDFS (read through WebHDFS): application and stage
  durations, executor CPU time, input/output bytes, shuffle bytes, shuffle
  write time and shuffle fetch wait time, spill, and the compression settings
  the application actually ran with.

Usage (stdlib only, runs on the monitoring host):

    # Everything for one Spark application; the window is taken from its event log
    python3 monitoring/runmetrics.py --app-id app-20261121064059-0001 -o run.json

    # Node metrics only, for an explicit window (epoch seconds or ISO 8601)
    python3 monitoring/runmetrics.py --start 2026-11-21T14:10:00+07:00 --end 2026-11-21T14:12:00+07:00

    # Also dump 1 s time series (CPU %, disk and network rates) to CSV
    python3 monitoring/runmetrics.py --app-id app-... --timeseries run-ts.csv

Units: bytes, seconds, percent. Task-level times are summed over all tasks
(task-seconds), so they can exceed the wall-clock duration.
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import os
import sys
import urllib.parse
import urllib.request
from datetime import datetime

PROMETHEUS = os.environ.get("PROMETHEUS_URL", "http://127.0.0.1:9090")
WEBHDFS = os.environ.get("WEBHDFS_URL", "http://100.116.4.96:9870/webhdfs/v1")
HDFS_USER = os.environ.get("HDFS_USER", "root")
EVENT_DIR = os.environ.get("SPARK_EVENT_DIR", "/spark-events")

# Physical block devices only: partitions are already excluded by node_exporter,
# device-mapper/md would double count, sr0 is the cloud-init CD-ROM.
DISK = 'device!~"dm-.*|md.*|sr.*|loop.*"'
TS_IF = 'device="tailscale0"'      # application traffic (plaintext, before WireGuard)
PHY_IF = 'device!="tailscale0"'    # NIC traffic (includes WireGuard-encapsulated packets)

SPARK_PROPS = [
    "spark.io.compression.codec",
    "spark.io.compression.zstd.level",
    "spark.shuffle.compress",
    "spark.shuffle.spill.compress",
    "spark.rdd.compress",
    "spark.broadcast.compress",
    "spark.checkpoint.compress",
    "spark.sql.parquet.compression.codec",
    "spark.sql.orc.compression.codec",
    "spark.executor.instances",
    "spark.executor.cores",
    "spark.executor.memory",
    "spark.sql.shuffle.partitions",
    "spark.default.parallelism",
    "spark.app.name",
]


# --------------------------------------------------------------------------- #
# HTTP helpers
# --------------------------------------------------------------------------- #
def _get(url: str, timeout: float = 60) -> bytes:
    with urllib.request.urlopen(url, timeout=timeout) as r:
        return r.read()


def prom(query: str, at: float) -> list[dict]:
    q = urllib.parse.urlencode({"query": query, "time": f"{at:.3f}"})
    data = json.loads(_get(f"{PROMETHEUS}/api/v1/query?{q}"))
    if data.get("status") != "success":
        raise RuntimeError(f"Prometheus error for {query!r}: {data}")
    return data["data"]["result"]


def prom_range(query: str, start: float, end: float, step: float = 1) -> list[dict]:
    q = urllib.parse.urlencode(
        {"query": query, "start": f"{start:.3f}", "end": f"{end:.3f}", "step": step}
    )
    data = json.loads(_get(f"{PROMETHEUS}/api/v1/query_range?{q}"))
    if data.get("status") != "success":
        raise RuntimeError(f"Prometheus error for {query!r}: {data}")
    return data["data"]["result"]


def by_node(result: list[dict], *extra: str) -> dict:
    out = {}
    for r in result:
        key = tuple([r["metric"].get("node", "?")] + [r["metric"].get(e, "") for e in extra])
        out[key if extra else key[0]] = float(r["value"][1])
    return out


# --------------------------------------------------------------------------- #
# Node metrics from Prometheus
# --------------------------------------------------------------------------- #
COUNTERS = {
    "cpu_seconds": "sum by (node, mode) (node_cpu_seconds_total)",
    "disk_read_bytes": f"sum by (node) (node_disk_read_bytes_total{{{DISK}}})",
    "disk_write_bytes": f"sum by (node) (node_disk_written_bytes_total{{{DISK}}})",
    "disk_read_ops": f"sum by (node) (node_disk_reads_completed_total{{{DISK}}})",
    "disk_write_ops": f"sum by (node) (node_disk_writes_completed_total{{{DISK}}})",
    "disk_io_seconds": f"max by (node) (node_disk_io_time_seconds_total{{{DISK}}})",
    "net_ts_rx_bytes": f"sum by (node) (node_network_receive_bytes_total{{{TS_IF}}})",
    "net_ts_tx_bytes": f"sum by (node) (node_network_transmit_bytes_total{{{TS_IF}}})",
    "net_phy_rx_bytes": f"sum by (node) (node_network_receive_bytes_total{{{PHY_IF}}})",
    "net_phy_tx_bytes": f"sum by (node) (node_network_transmit_bytes_total{{{PHY_IF}}})",
}

# Instantaneous rates used for peaks and time series.
RATES = {
    "cpu_util_pct": '100 * (1 - avg by (node) (rate(node_cpu_seconds_total{mode="idle"}[3s])))',
    "cpu_iowait_pct": '100 * avg by (node) (rate(node_cpu_seconds_total{mode="iowait"}[3s]))',
    "cpu_steal_pct": '100 * avg by (node) (rate(node_cpu_seconds_total{mode="steal"}[3s]))',
    "mem_used_bytes": "sum by (node) (node_memory_MemTotal_bytes - node_memory_MemAvailable_bytes)",
    "disk_read_Bps": f"sum by (node) (rate(node_disk_read_bytes_total{{{DISK}}}[3s]))",
    "disk_write_Bps": f"sum by (node) (rate(node_disk_written_bytes_total{{{DISK}}}[3s]))",
    "net_ts_rx_Bps": f"sum by (node) (rate(node_network_receive_bytes_total{{{TS_IF}}}[3s]))",
    "net_ts_tx_Bps": f"sum by (node) (rate(node_network_transmit_bytes_total{{{TS_IF}}}[3s]))",
    "net_phy_rx_Bps": f"sum by (node) (rate(node_network_receive_bytes_total{{{PHY_IF}}}[3s]))",
    "net_phy_tx_Bps": f"sum by (node) (rate(node_network_transmit_bytes_total{{{PHY_IF}}}[3s]))",
}


def node_metrics(start: float, end: float) -> dict:
    """Per-node totals, averages and peaks over [start, end]."""
    window = max(end - start, 1.0)
    w = f"{math.ceil(window)}s"
    ncpu = by_node(prom('count by (node) (node_cpu_seconds_total{mode="idle"})', end))
    up = by_node(prom('up{job="node"}', end))

    deltas: dict[str, dict] = {}
    for name, q in COUNTERS.items():
        extra = ("mode",) if name == "cpu_seconds" else ()
        a, b = by_node(prom(q, start), *extra), by_node(prom(q, end), *extra)
        deltas[name] = {k: max(b[k] - a.get(k, b[k]), 0.0) for k in b}

    peaks = {n: by_node(prom(f"max_over_time(({q})[{w}:1s])", end)) for n, q in RATES.items()}
    mem_avg = by_node(prom(f"avg_over_time(({RATES['mem_used_bytes']})[{w}:1s])", end))

    nodes = {}
    for node in sorted(up):
        cpu = {mode: v for (n, mode), v in deltas["cpu_seconds"].items() if n == node}
        if not cpu:
            nodes[node] = {"up": up[node] == 1, "error": "no samples in window"}
            continue
        total = sum(cpu.values()) or 1.0
        busy = total - cpu.get("idle", 0) - cpu.get("iowait", 0) - cpu.get("steal", 0)
        d = {k: v.get(node, 0.0) for k, v in deltas.items() if k != "cpu_seconds"}
        nodes[node] = {
            "up": up[node] == 1,
            "ncpu": int(ncpu.get(node, 0)),
            "cpu_busy_seconds": busy,
            "cpu_user_seconds": cpu.get("user", 0) + cpu.get("nice", 0),
            "cpu_system_seconds": cpu.get("system", 0) + cpu.get("irq", 0) + cpu.get("softirq", 0),
            "cpu_iowait_seconds": cpu.get("iowait", 0),
            "cpu_steal_seconds": cpu.get("steal", 0),
            "cpu_util_avg_pct": 100 * busy / total,
            "cpu_iowait_avg_pct": 100 * cpu.get("iowait", 0) / total,
            "cpu_steal_avg_pct": 100 * cpu.get("steal", 0) / total,
            "cpu_util_peak_pct": peaks["cpu_util_pct"].get(node),
            "mem_used_avg_bytes": mem_avg.get(node),
            "mem_used_peak_bytes": peaks["mem_used_bytes"].get(node),
            **d,
            "disk_util_avg_pct": 100 * d["disk_io_seconds"] / window,
            "disk_read_avg_Bps": d["disk_read_bytes"] / window,
            "disk_write_avg_Bps": d["disk_write_bytes"] / window,
            "disk_read_peak_Bps": peaks["disk_read_Bps"].get(node),
            "disk_write_peak_Bps": peaks["disk_write_Bps"].get(node),
            "net_ts_rx_avg_Bps": d["net_ts_rx_bytes"] / window,
            "net_ts_tx_avg_Bps": d["net_ts_tx_bytes"] / window,
            "net_ts_rx_peak_Bps": peaks["net_ts_rx_Bps"].get(node),
            "net_ts_tx_peak_Bps": peaks["net_ts_tx_Bps"].get(node),
            "net_phy_rx_peak_Bps": peaks["net_phy_rx_Bps"].get(node),
            "net_phy_tx_peak_Bps": peaks["net_phy_tx_Bps"].get(node),
        }

    workers = [v for v in nodes.values() if "error" not in v]
    cluster = {
        k: sum(v[k] for v in workers)
        for k in (
            "cpu_busy_seconds", "cpu_iowait_seconds", "cpu_steal_seconds",
            "disk_read_bytes", "disk_write_bytes",
            "net_ts_rx_bytes", "net_ts_tx_bytes", "net_phy_rx_bytes", "net_phy_tx_bytes",
        )
    }
    return {"window": {"start": start, "end": end, "seconds": window}, "nodes": nodes, "cluster": cluster}


def timeseries(start: float, end: float, path: str) -> int:
    rows = 0
    with open(path, "w", newline="") as f:
        out = csv.writer(f)
        out.writerow(["timestamp", "t_rel_s", "node", "metric", "value"])
        for name, q in RATES.items():
            for series in prom_range(q, start, end):
                node = series["metric"].get("node", "?")
                for ts, val in series["values"]:
                    out.writerow([f"{ts:.0f}", f"{ts - start:.0f}", node, name, val])
                    rows += 1
    return rows


# --------------------------------------------------------------------------- #
# Spark event log (WebHDFS)
# --------------------------------------------------------------------------- #
def _webhdfs(path: str, op: str) -> bytes:
    q = urllib.parse.urlencode({"op": op, "user.name": HDFS_USER})
    return _get(f"{WEBHDFS}{urllib.parse.quote(path)}?{q}", timeout=300)


def _list(path: str) -> list[dict]:
    return json.loads(_webhdfs(path, "LISTSTATUS"))["FileStatuses"]["FileStatus"]


def _decompress(name: str, raw: bytes) -> bytes:
    if name.endswith(".zstd"):
        try:
            from compression import zstd  # Python 3.14+
            return zstd.decompress(raw)
        except ImportError:
            import subprocess
            return subprocess.run(["zstd", "-dc"], input=raw, capture_output=True, check=True).stdout
    if name.endswith((".lz4", ".snappy", ".lzf")):
        raise SystemExit(f"{name}: unsupported event log codec; set spark.eventLog.compression.codec=zstd")
    return raw


def find_event_log(app_id: str) -> list[str]:
    """Return the event log file(s) of an application, in order.

    Spark 4 writes rolling logs by default: a directory eventlog_v2_<app>/ holding
    events_<n>_<app>[.zstd] files. Single-file (v1) logs are also accepted.
    """
    for s in _list(EVENT_DIR):
        name = s["pathSuffix"]
        if name == f"eventlog_v2_{app_id}" and s["type"] == "DIRECTORY":
            parts = [p["pathSuffix"] for p in _list(f"{EVENT_DIR}/{name}") if p["pathSuffix"].startswith("events_")]
            parts.sort(key=lambda n: int(n.split("_")[1]))
            return [f"{EVENT_DIR}/{name}/{p}" for p in parts]
        if name.startswith(app_id) and s["type"] == "FILE":
            if name.endswith(".inprogress"):
                print(f"warning: {name} is still in progress", file=sys.stderr)
            return [f"{EVENT_DIR}/{name}"]
    raise SystemExit(f"No event log for {app_id} in {EVENT_DIR}")


def read_events(app_id: str):
    paths = find_event_log(app_id)
    for path in paths:
        for line in _decompress(path, _webhdfs(path, "OPEN")).splitlines():
            if line.strip():
                yield json.loads(line)


def _sum(dst: dict, src: dict | None, keys: dict) -> None:
    for out_key, in_key in keys.items():
        dst[out_key] = dst.get(out_key, 0) + (src or {}).get(in_key, 0)


TASK_KEYS = {
    "executor_run_ms": "Executor Run Time",
    "executor_cpu_ns": "Executor CPU Time",
    "deserialize_cpu_ns": "Executor Deserialize CPU Time",
    "jvm_gc_ms": "JVM GC Time",
    "memory_spilled_bytes": "Memory Bytes Spilled",
    "disk_spilled_bytes": "Disk Bytes Spilled",
}
SHUFFLE_READ_KEYS = {
    "shuffle_remote_bytes_read": "Remote Bytes Read",
    "shuffle_remote_bytes_read_to_disk": "Remote Bytes Read To Disk",
    "shuffle_local_bytes_read": "Local Bytes Read",
    "shuffle_fetch_wait_ms": "Fetch Wait Time",
    "shuffle_records_read": "Total Records Read",
    "shuffle_remote_blocks": "Remote Blocks Fetched",
    "shuffle_local_blocks": "Local Blocks Fetched",
}
SHUFFLE_WRITE_KEYS = {
    "shuffle_bytes_written": "Shuffle Bytes Written",
    "shuffle_write_ns": "Shuffle Write Time",
    "shuffle_records_written": "Shuffle Records Written",
}
INPUT_KEYS = {"input_bytes": "Bytes Read", "input_records": "Records Read"}
OUTPUT_KEYS = {"output_bytes": "Bytes Written", "output_records": "Records Written"}


def _finish(m: dict) -> dict:
    """Convert raw units to seconds and derive shuffle totals."""
    out = {k: v for k, v in m.items() if not k.endswith(("_ms", "_ns"))}
    for k, v in m.items():
        if k.endswith("_ms"):
            out[k[:-3] + "_s"] = v / 1e3
        elif k.endswith("_ns"):
            out[k[:-3] + "_s"] = v / 1e9
    out["shuffle_bytes_read"] = out.get("shuffle_remote_bytes_read", 0) + out.get("shuffle_local_bytes_read", 0)
    # Time tasks spent blocked on shuffle I/O (writing map output + waiting for remote blocks).
    out["shuffle_io_s"] = out.get("shuffle_write_s", 0) + out.get("shuffle_fetch_wait_s", 0)
    return out


def spark_metrics(app_id: str) -> dict:
    path = f"{EVENT_DIR}/*{app_id}*"
    app: dict = {"app_id": app_id, "executors": {}}
    props: dict = {}
    stages: dict = {}
    totals: dict = {}
    failed_tasks = 0

    for ev in read_events(app_id):
        kind = ev.get("Event")
        if kind == "SparkListenerApplicationStart":
            app["name"] = ev.get("App Name")
            app["start_ms"] = ev["Timestamp"]
        elif kind == "SparkListenerApplicationEnd":
            app["end_ms"] = ev["Timestamp"]
        elif kind == "SparkListenerEnvironmentUpdate":
            sp = ev.get("Spark Properties", {})
            props = dict(sp) if isinstance(sp, list) else sp
        elif kind == "SparkListenerExecutorAdded":
            app["executors"][ev["Executor ID"]] = ev["Executor Info"]["Host"]
        elif kind == "SparkListenerTaskEnd":
            info, tm = ev.get("Task Info", {}), ev.get("Task Metrics") or {}
            if info.get("Failed"):
                failed_tasks += 1
            key = (ev["Stage ID"], ev.get("Stage Attempt ID", 0))
            st = stages.setdefault(key, {"metrics": {}, "tasks": 0, "hosts": {}})
            st["tasks"] += 1
            host = info.get("Host", "?")
            st["hosts"][host] = st["hosts"].get(host, 0) + 1
            for acc in (st["metrics"], totals):
                _sum(acc, tm, TASK_KEYS)
                _sum(acc, tm.get("Shuffle Read Metrics"), SHUFFLE_READ_KEYS)
                _sum(acc, tm.get("Shuffle Write Metrics"), SHUFFLE_WRITE_KEYS)
                _sum(acc, tm.get("Input Metrics"), INPUT_KEYS)
                _sum(acc, tm.get("Output Metrics"), OUTPUT_KEYS)
        elif kind == "SparkListenerStageCompleted":
            si = ev["Stage Info"]
            key = (si["Stage ID"], si.get("Stage Attempt ID", 0))
            st = stages.setdefault(key, {"metrics": {}, "tasks": 0, "hosts": {}})
            st.update(
                name=si.get("Stage Name", ""),
                submitted_ms=si.get("Submission Time"),
                completed_ms=si.get("Completion Time"),
                failure=si.get("Failure Reason"),
            )

    if "start_ms" not in app:
        raise SystemExit(f"{path}: no SparkListenerApplicationStart event")
    end_ms = app.get("end_ms") or max(
        (s.get("completed_ms") or 0 for s in stages.values()), default=app["start_ms"]
    )

    stage_rows, shuffle_stage_wall = [], 0.0
    for (sid, att), st in sorted(stages.items()):
        m = _finish(st["metrics"])
        wall = None
        if st.get("submitted_ms") and st.get("completed_ms"):
            wall = (st["completed_ms"] - st["submitted_ms"]) / 1e3
        writes, reads = m.get("shuffle_bytes_written", 0) > 0, m.get("shuffle_bytes_read", 0) > 0
        if wall and (writes or reads):
            shuffle_stage_wall += wall
        stage_rows.append({
            "stage_id": sid, "attempt": att, "name": st.get("name", ""), "tasks": st["tasks"],
            "wall_s": wall, "shuffle_map": writes, "shuffle_reduce": reads,
            "tasks_per_host": st["hosts"], "failure": st.get("failure"), **m,
        })

    return {
        "app_id": app_id,
        "name": app.get("name"),
        "event_log": path,
        "completed": "end_ms" in app,
        "start": app["start_ms"] / 1e3,
        "end": end_ms / 1e3,
        "duration_s": (end_ms - app["start_ms"]) / 1e3,
        "executors": app["executors"],
        "failed_tasks": failed_tasks,
        "config": {k: props.get(k) for k in SPARK_PROPS if k in props},
        "totals": _finish(totals),
        # Wall-clock time of stages that write or read shuffle data.
        "shuffle_stages_wall_s": shuffle_stage_wall,
        "stages": stage_rows,
    }


# --------------------------------------------------------------------------- #
def parse_time(s: str) -> float:
    try:
        return float(s)
    except ValueError:
        return datetime.fromisoformat(s).timestamp()


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--app-id", help="Spark application id; its event log defines the window")
    ap.add_argument("--start", help="window start (epoch seconds or ISO 8601)")
    ap.add_argument("--end", help="window end (epoch seconds or ISO 8601)")
    ap.add_argument("--pad", type=float, default=0.0, help="seconds added before/after the window")
    ap.add_argument("--timeseries", metavar="CSV", help="also write 1 s time series to this CSV")
    ap.add_argument("-o", "--output", help="write JSON here instead of stdout")
    args = ap.parse_args()

    result: dict = {"collected_at": datetime.now().astimezone().isoformat()}
    if args.app_id:
        result["spark"] = spark_metrics(args.app_id)
        start, end = result["spark"]["start"], result["spark"]["end"]
    elif args.start and args.end:
        start, end = parse_time(args.start), parse_time(args.end)
    else:
        ap.error("give --app-id or both --start and --end")
    start, end = start - args.pad, end + args.pad
    result["node"] = node_metrics(start, end)
    if args.timeseries:
        n = timeseries(start, end, args.timeseries)
        result["timeseries_csv"] = {"path": args.timeseries, "rows": n}

    text = json.dumps(result, indent=2, default=str)
    if args.output:
        with open(args.output, "w") as f:
            f.write(text + "\n")
    else:
        print(text)


if __name__ == "__main__":
    main()
