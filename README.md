# USTH InfraCloud & Big Data Project

> **Infrastructure as Code (IaC):** The virtual machine setup guide and technical troubleshooting report are documented in [docs/vm_setup_report.md](docs/vm_setup_report.md). Automated Terraform provisioning files are located in [terraform/](terraform/).
>
> **Master Node Setup:** The master node deployment, connectivity diagnosis, and service configurations are documented in [MASTER_SETUP_REPORT.md](MASTER_SETUP_REPORT.md).

---

## Compression study: repository map

| Path | Contents |
| --- | --- |
| [terraform/](terraform/), [docs/vm_setup_report.md](docs/vm_setup_report.md) | Worker VMs (KVM/libvirt) and their setup report |
| [hdfs/](hdfs/), [spark/](spark/), [usthcluster.slice](usthcluster.slice) | HDFS 3.5.0 and Spark 4.2.1 deployment over Tailscale, with resource limits |
| [monitoring/](monitoring/) | node_exporter, Prometheus, and `runmetrics.py`, which turns one run into CPU, memory, disk, network and shuffle measurements |
| [datasets/wiki/](datasets/wiki/) | English Wikipedia dump: download, text extraction, 256 MiB–2 GiB subsets (checksums in `SHA256SUMS`), and HDFS upload |
| [jobs/benchmark.py](jobs/benchmark.py) | The three workloads (`shufflecopy` I/O-bound, `textstats` balanced, `fingerprint` CPU-bound) and the `prepare` job that writes the storage-compressed variants |
| [experiments/](experiments/) | Intrinsic codec benchmark, the experiment-matrix driver, and the analysis and plotting script |
| [results/](results/) | Raw per-run JSON (`raw/`, and replaced runs in `superseded/`), codec benchmark, summary CSVs and tables, figures |
| [docs/report/](docs/report/), [docs/report.md](docs/report.md) | 4-page report (`main.tex`), full report (`full_report.tex`, `report.md`) |
| [docs/slides/](docs/slides/) | Presentation slides (Beamer) |

### Datasets

The input text is not in the repository (about 1.6 GB of dump and 4 GB of datasets). One command downloads the Wikipedia dump of 1 November 2026, checks its SHA-1, extracts the text, cuts the four datasets and checks that they are byte-identical to the ones used in the experiments (`datasets/wiki/SHA256SUMS`):

```bash
bash datasets/wiki/download.sh ~/usth-data/wiki    # writes ~/usth-data/wiki/datasets/wiki-{256m,512m,1g,2g}.txt
```

Wikimedia removes old dumps after a few months; if the download fails, set `WIKI_MIRROR` to a mirror that keeps the `20261101` dump (see the comment at the top of the script).

### Re-analysing the results without a cluster

All measurements are committed, so the summaries, tables and figures can be regenerated from `results/raw/` alone:

```bash
python3 -m venv ~/usth-data/venv && ~/usth-data/venv/bin/pip install pandas numpy matplotlib
~/usth-data/venv/bin/python experiments/analyze.py                    # results/summary/*.csv, figures
~/usth-data/venv/bin/python experiments/report_tables.py > results/summary/tables.md
~/usth-data/venv/bin/python experiments/overhead_analysis.py > results/summary/overhead.md
~/usth-data/venv/bin/python experiments/slide_figures.py             # slide figures
```

To reproduce the measurements after the cluster is up:

```bash
bash monitoring/prometheus.sh start                                   # laptop
bash datasets/wiki/download.sh ~/usth-data/wiki                      # dump -> verified datasets
# copy the subsets to worker-1, then on worker-1:
bash datasets/wiki/upload_hdfs.sh ~/wiki-datasets
bash experiments/codec_bench.sh /path/to/wiki-256m.txt > results/codec_bench.json   # on worker-1
python3 experiments/run_matrix.py                                     # laptop, about 8–9 h, resumable
~/usth-data/venv/bin/python experiments/analyze.py                    # summaries and figures
```

## Cluster setup

Join the master and workers to the same tailnet. Follow the [HDFS setup](hdfs/README.md) for the NameNode, DataNodes, and storage quota, then the [Spark setup](spark/README.md) for distributed jobs and container memory limits.

The [master node setup report](MASTER_SETUP_REPORT.md) records the deployed configuration, connectivity diagnosis, and verification results.

## Tailscale on WSL2: install and fix connectivity

Use this section **inside the Ubuntu/Debian WSL2 distro that will join the tailnet**.

> **Important for WSL2:** Do not run independent Tailscale instances on both the Windows host and its WSL2 distro as a default setup. They can interfere with networking. If multiple WSL distros share a network namespace, avoid running multiple `tailscaled` instances that each try to create `tailscale0`. Choose the location where Tailscale should run before configuring the HDFS endpoint. Tailscale's [WSL2 guide](https://tailscale.com/docs/install/windows/wsl2) discusses this limitation.

### 1. Enable systemd in WSL2 (if needed)

Check inside the target distro:

```bash
ps -p 1 -o comm=
systemctl is-system-running
```

If PID 1 is not `systemd`, edit `/etc/wsl.conf` and **preserve other existing settings**, adding:

```ini
[boot]
systemd=true
```

Then run **in Windows PowerShell** (this stops all running WSL distros, including their containers):

```powershell
wsl --shutdown
```

Open the distro again and confirm `ps -p 1 -o comm=` shows `systemd`.

### 2. Install Tailscale and start the daemon

Inside the WSL distro:

```bash
# Official Tailscale Linux installation script
curl -fsSL https://tailscale.com/install.sh | sh

sudo systemctl enable --now tailscaled
sudo systemctl status tailscaled --no-pager -l

# Only required to log in / join the tailnet for the first time
sudo tailscale up

tailscale status
tailscale ip -4
```

The node must be authorized in the same tailnet as the other machines. When it is already authenticated, a daemon restart normally does **not** require `tailscale up` again.

### 3. Fix `tailscale0: device or resource busy`

Symptom in `journalctl`:

```text
TUN device tailscale0 is busy
... tstun.New("tailscale0"): device or resource busy
```

A previous process may still hold `/dev/net/tun`, or another Tailscale instance in a shared WSL network namespace may own the interface. Find the owner first:

```bash
sudo systemctl stop tailscaled
sudo lsof -n /dev/net/tun
sudo pgrep -a tailscaled
ip link show tailscale0
```

If the owner is a **stale `tailscaled` process** (not a daemon still needed by another distro), stop that exact PID:

```bash
sudo kill -TERM <STALE_PID>
# Check again; use kill -KILL only if that same stale process will not exit
sudo lsof -n /dev/net/tun
sudo pgrep -a tailscaled
```

If no process holds the device but the old interface remains, delete it **only after verifying it is orphaned**:

```bash
sudo ip link delete tailscale0
```

Then restart:

```bash
sudo systemctl reset-failed tailscaled
sudo systemctl start tailscaled
sudo systemctl status tailscaled --no-pager -l
```

If WSL cannot release a stuck process or reports cgroup I/O errors, close active jobs, then use `wsl --shutdown` in Windows PowerShell and restart the distro. **Do not delete `/var/lib/tailscale/tailscaled.state`**: it contains the node's identity/state and deletion can require reauthentication.

### 4. Fix TSMP success but ICMP/TCP timeout

A successful `tailscale ping` or `tailscale ping --tsmp` verifies connectivity between Tailscale peers, **not** application-level TCP connectivity. For a WSL node, run:

```bash
tailscale status
tailscale ip -4
ip -4 addr show dev tailscale0
ip rule show
ip route show table 52
sudo journalctl -u tailscaled -n 80 --no-pager
```

In normal kernel-TUN mode, the interface should carry the node's tailnet IPv4 (for example, `inet 100.x.y.z/32`). If `tailscale ip -4` reports an address but `ip -4 addr show dev tailscale0` does not show it, reset the daemon-managed interface first:

```bash
sudo systemctl restart tailscaled
sudo tailscale set --shields-up=false
ip -4 addr show dev tailscale0
```

**Do not manually hard-code the Tailscale IP or add a broad `100.64.0.0/10` route as a permanent fix.** Tailscale manages device addresses and policy routes. If the IPv4 address is still absent, inspect daemon logs, WSL/TUN support and competing instances rather than changing Hadoop settings.

Check the TUN device when relevant:

```bash
ls -l /dev/net/tun
lsmod | grep '^tun' || true
# Only if the TUN device/module is missing and the WSL kernel supports it:
sudo modprobe tun
```

From another machine logged in to **the same tailnet**, replace the example IP with the target WSL node's `tailscale ip -4`:

```bash
tailscale ping <TAILSCALE_IP>
tailscale ping --tsmp <TAILSCALE_IP>
tailscale ping --icmp <TAILSCALE_IP>
nc -vz -w 5 <TAILSCALE_IP> 9000
```

If TSMP works but ICMP/TCP fail, also check **Tailscale access controls** and host firewall; TSMP alone does not prove those data packets are permitted. In the [Tailscale Admin Console](https://login.tailscale.com/admin/acls), allow the source node to reach the destination on `tcp:9000` if existing policy does not already allow it. If UFW is enabled on the target WSL distro, a narrow example rule is:

```bash
# Replace with the actual source node's Tailscale IP
sudo ufw allow in on tailscale0 from <CLIENT_TAILSCALE_IP> to any port 9000 proto tcp
```

When TCP is still blocked, observe packets at the WSL interface while retrying the connection from the other machine:

```bash
sudo tcpdump -ni tailscale0 'tcp port 9000 or icmp'
```

**Interpretation:** no SYN seen means investigate the tailnet policy/routing before WSL; SYN seen with no reply means inspect WSL firewall or Docker forwarding; successful TCP only proves the port is reachable, not that HDFS DataNodes registered or file reads/writes work.

The multi-host Compose files use host networking. On the master, `ss -lnt '( sport = :9000 or sport = :9870 )'` should show the master's Tailscale IP. Verify NameNode RPC with `hdfs dfsadmin -report` before changing firewalls or Tailscale settings. Preserve the NameNode volume when switching from loopback to Tailscale.

Useful references: [Tailscale for Linux](https://tailscale.com/docs/install/linux), [Tailscale CLI](https://tailscale.com/docs/reference/tailscale-cli), [Tailscale on WSL2](https://tailscale.com/docs/install/windows/wsl2), [WSL systemd](https://learn.microsoft.com/windows/wsl/systemd).
