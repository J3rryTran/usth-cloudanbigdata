# Infrastructure as Code (IaC) Report: Multi-Node Worker Cluster Setup with Terraform & KVM/Libvirt

**Project:** USTH InfraCloud Project — Experimental Evaluation of Data Compression in Hadoop & Spark  
**Architecture:** Hybrid Cluster (Dedicated Remote Master via Tailscale + 2 Local KVM Worker VMs)  
**Date:** November 20, 2026  
**Companion Report:** [Master Node Setup Report (`MASTER_SETUP_REPORT.md`)](../MASTER_SETUP_REPORT.md)  
**Status:** Worker Infrastructure & Environment Fully Provisioned; Configs Aligned with Master; Ready for Service Launch  

---

## 1. Overview and Objectives

Section 2 of the project specification (`ProjectUSTH.pdf`) mandates a distributed execution environment consisting of a Master node (Hadoop NameNode / Spark Master) and multiple distributed Worker nodes (HDFS DataNodes / Spark Workers) to benchmark data compression algorithms (Snappy, LZ4, Gzip, Zstandard) under I/O-bound, CPU-bound, and balanced workloads.

To meet these requirements, we established a hybrid distributed topology:
1. **Master Node:** Hosted on a dedicated remote server (`node332`), deployed and documented in [`MASTER_SETUP_REPORT.md`](../MASTER_SETUP_REPORT.md).
   - Tailscale VPN Address: `100.116.4.96` (`MASTER_TS_IP`).
   - Runs Hadoop 3.5.0 NameNode (RPC `9000`, Web UI `9870`).
   - Runs Apache Spark 4.2.1 Master (RPC `7077`, Web UI `8082`).
   - Runs a local HDFS DataNode (`100.116.4.96:9866`).
   - Enforces a 20 GB HDFS root space quota (`20,000,000,000` bytes) and a 2 GB container memory cap via `usthcluster.slice`.
2. **Worker Nodes:** Two virtual machines (`worker-1` and `worker-2`) provisioned on the local physical Linux host using **Terraform** and **KVM/Libvirt**.
   - Each VM runs an HDFS DataNode and a Spark Worker container.
   - Connected directly to the Master over Tailscale routed through the host bridge.
   - Each VM assigns 512 MiB to its DataNode and 1,536 MiB to its Spark Worker, respecting cluster resource limits.

---

## 2. Infrastructure Architecture & Network Topology

```
+---------------------------------------------------------------------------------------------------+
| Remote Master Server (node332) — Documented in MASTER_SETUP_REPORT.md                            |
|  - Tailscale VPN IP: 100.116.4.96 (MASTER_TS_IP)                                                  |
|  - HDFS NameNode: RPC 100.116.4.96:9000 | Web UI http://100.116.4.96:9870                         |
|  - Spark Master:  RPC spark://100.116.4.96:7077 | Web UI http://100.116.4.96:8082                |
|  - HDFS DataNode (Master local): 100.116.4.96:9866                                                |
|  - Storage Quota: 20 GB on HDFS / (dfs.replication=2)                                            |
|  - Cgroup Slice: usthcluster.slice (MemoryMax=2000000000)                                         |
+---------------------------------------------------------------------------------------------------+
                                                  ^
                                                  | Tailscale Encrypted Mesh (Peer-to-Peer)
                                                  v
+---------------------------------------------------------------------------------------------------+
| Local Physical Host: CachyOS Linux (x86_64, Kernel 7.3.4, 16 vCPUs, 16GB RAM)                     |
|  - Tailscale VPN IP: 100.116.163.48 (laptopdangia)                                               |
|  - Hypervisor: Linux KVM + Libvirt (qemu:///system)                                              |
|  - Virtual Network Bridge: virbr0 (192.168.122.0/24, Gateway: 192.168.122.1)                     |
|  - Libvirt Storage Pool: userpool (/home/minhdangia/libvirt-pool)                                 |
|                                                                                                   |
|  +--------------------------------------------+  +--------------------------------------------+   |
|  | Guest VM: worker-1                         |  | Guest VM: worker-2                         |   |
|  |  - IP: 192.168.122.101/24 (NODE_TS_IP)     |  |  - IP: 192.168.122.102/24 (NODE_TS_IP)     |   |
|  |  - vCPUs: 2 | RAM: 3072 MB                 |  |  - vCPUs: 2 | RAM: 3072 MB                 |   |
|  |  - Disk: 20 GB QCOW2 (18 GB free)         |  |  - Disk: 20 GB QCOW2 (18 GB free)         |   |
|  |  - OS: Ubuntu 22.04 LTS (Jammy)            |  |  - OS: Ubuntu 22.04 LTS (Jammy)            |   |
|  |  - Runtime: Docker 29.1.3 + Compose v2     |  |  - Runtime: Docker 29.1.3 + Compose v2     |   |
|  |  - Mounts: datanode-data, /data/spark      |  |  - Mounts: datanode-data, /data/spark      |   |
|  |  - Memory Caps: DataNode 512M, Spark 1536M |  |  - Memory Caps: DataNode 512M, Spark 1536M |   |
|  |  - Target Services: HDFS DataNode 1,       |  |  - Target Services: HDFS DataNode 2,       |   |
|  |                     Spark Worker 1         |  |                     Spark Worker 2         |   |
|  +--------------------------------------------+  +--------------------------------------------+   |
+---------------------------------------------------------------------------------------------------+
```

### Resource Allocation Summary

| Node Name | Role | Host / Subnet | IP Address | vCPUs | Memory Cap | Storage Cap |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **node332** (Master) | NameNode / Spark Master | Remote Server | `100.116.4.96` (`MASTER_TS_IP`) | - | 2 GB slice (`MemoryMax`) | 20 GB HDFS Quota |
| **worker-1** | HDFS DataNode 1 / Spark Worker 1 | Local KVM Guest | `192.168.122.101` (`NODE_TS_IP`) | 2 | 3072 MB VM (512M DN / 1.5G Spark) | 20 GB Root Disk |
| **worker-2** | HDFS DataNode 2 / Spark Worker 2 | Local KVM Guest | `192.168.122.102` (`NODE_TS_IP`) | 2 | 3072 MB VM (512M DN / 1.5G Spark) | 20 GB Root Disk |

---

## 3. Infrastructure Provisioning via Terraform

All infrastructure files are maintained under [`terraform/`](../terraform/):

### 3.1 Parameterized Multi-Worker Map (`terraform/variables.tf`)
```hcl
variable "workers" {
  type = map(object({
    ip        = string
    memory    = number
    vcpu      = number
    disk_size = number
  }))
  default = {
    "worker-1" = {
      ip        = "192.168.122.101"
      memory    = 3072
      vcpu      = 2
      disk_size = 21474836480 # 20 GB
    }
    "worker-2" = {
      ip        = "192.168.122.102"
      memory    = 3072
      vcpu      = 2
      disk_size = 21474836480 # 20 GB
    }
  }
}
```

### 3.2 COW Volume & Domain Provisioning (`terraform/main.tf`)
- **Base Volume:** Declared once using the Ubuntu 22.04 cloud image (`jammy-server-cloudimg-amd64.img`):
  ```hcl
  resource "libvirt_volume" "base_img" {
    name   = "ubuntu-base.qcow2"
    pool   = "userpool"
    source = var.image_path
    format = "qcow2"
  }
  ```
- **Resized COW Disks:** Each worker inherits from `ubuntu-base.qcow2` with an expanded size of 20 GB (`21474836480` bytes):
  ```hcl
  resource "libvirt_volume" "worker_disk" {
    for_each       = var.workers
    name           = "${each.key}.qcow2"
    pool           = "userpool"
    base_volume_id = libvirt_volume.base_img.id
    size           = each.value.disk_size
    format         = "qcow2"
  }
  ```
- **Cloud-Init Metadata & Netplan Injection:**
  ```hcl
  resource "libvirt_cloudinit_disk" "cloudinit" {
    for_each       = var.workers
    name           = "cloudinit-${each.key}.iso"
    pool           = "userpool"
    user_data      = templatefile("${path.module}/cloud_init.cfg.tftpl", { hostname = each.key })
    network_config = templatefile("${path.module}/network_config.cfg.tftpl", { ip = each.value.ip })
  }
  ```

### 3.3 Automated SSH Key Injection (`terraform/cloud_init.cfg.tftpl`)
Public ED25519 key (`ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIAD13b0cE+T8pfn5d3/6Qv6Q0l7G245XUqPZ5Vv6uS8P minhdangia@laptopdangia`) is injected into `/home/ubuntu/.ssh/authorized_keys`, allowing seamless, passwordless automated administration.

---

## 4. Master Node Verification & Integration

As documented in [`MASTER_SETUP_REPORT.md`](../MASTER_SETUP_REPORT.md), the remote Master node (`100.116.4.96`) was audited and verified over Tailscale:

### 4.1 Service Endpoints & Cluster Health
| Service on Master | Endpoint | Status | Verified Details |
| :--- | :--- | :--- | :--- |
| **HDFS NameNode RPC** | `hdfs://100.116.4.96:9000` | ACTIVE | Cluster ID `CID-b832af20-314a-4342-af4e-90944157b023`, Software Version `3.5.0` |
| **HDFS NameNode UI** | `http://100.116.4.96:9870` | ACTIVE | HTTP 302/200; 1 live local DataNode (`100.116.4.96:9866`) |
| **Spark Master RPC** | `spark://100.116.4.96:7077` | ACTIVE | Listening on host network |
| **Spark Master UI** | `http://100.116.4.96:8082` | ACTIVE | Status `ALIVE`, 0 remote workers connected |

### 4.2 Configuration Alignment
The Master deployment resolved the previous single `TS_IP` ambiguity by splitting variables:
- `MASTER_TS_IP=100.116.4.96`: Shared destination for NameNode RPC and Spark Master.
- `NODE_TS_IP`: Worker's own address (`192.168.122.101` for worker-1, `192.168.122.102` for worker-2) for inter-node block transfers (`9866`, `9864`, `9867`) and Spark worker communications (`7078`, `8081`).
- `HDFS_REPLICATION=2`: Storage policy matching the 2-worker + 1-master cluster.
- `USTH_CGROUP_PARENT=usthcluster.slice`: Enforces memory limits across all service containers.

---

## 5. Worker Guest Environment & Runtime Preparation

### 5.1 Docker Engine & Compose v2
Docker was installed and verified on both guest VMs:
- **`worker-1`:** Docker version `29.1.3`, build `29.1.3-0ubuntu3~22.04.2`, Docker Compose `v2.40.3`.
- **`worker-2`:** Docker version `29.1.3`, build `29.1.3-0ubuntu3~22.04.2`, Docker Compose `v2.40.3`.
- Group membership: User `ubuntu` added to group `docker` on both VMs.

### 5.2 Storage Mount Directories & Cgroups
Created required mount targets and verified slices:
- `/data/hdfs/datanode` and Docker named volume `datanode-data` (HDFS block storage)
- `/data/spark`
- `/data/spark/local` (Spark local shuffle & spill storage)
- `/data/spark/work` (Spark worker working directory)
- Installed and synchronized [`usthcluster.slice`](../usthcluster.slice) for cgroup v2 resource limits.

### 5.3 Codebase Synchronization
The project repository files (including updated `hdfs/compose-worker.yaml`, `spark/compose-spark-worker.yaml`, `generate-conf.sh`, and `MASTER_SETUP_REPORT.md`) were synchronized directly to `/home/ubuntu/usth-cloudanbigdata/` on both worker VMs using `rsync`.

### 5.4 Guest-to-Master Direct Connectivity
Because the host forwards packets between `virbr0` and `tailscale0`, both guest VMs can communicate directly with the remote Master node without VPN clients inside the guests:
```bash
# Executed from inside worker-1 (192.168.122.101):
ubuntu@worker-1:~$ curl -I -s http://100.116.4.96:9870
HTTP/1.1 302 Found
Location: http://100.116.4.96:9870/index.html

# Executed from inside worker-2 (192.168.122.102):
ubuntu@worker-2:~$ curl -I -s http://100.116.4.96:9870
HTTP/1.1 302 Found
Location: http://100.116.4.96:9870/index.html
```

---

## 6. Engineering Issues & Solutions Matrix

During deployment, several critical virtualization and networking challenges were encountered and resolved:

| # | Symptom / Error | Root Cause | Engineering Solution |
| :--- | :--- | :--- | :--- |
| **1** | `Unsupported argument / block: source, format, disk` during `terraform plan` | Provider version drift (`dmacvicar/libvirt >= 0.7.0` fetched v0.9.x, which broke declarative schema) | Pinned `libvirt` provider to `0.7.6` in `main.tf` and executed `terraform init -upgrade`. |
| **2** | `Cannot access storage file ... (as uid:952, gid:952): Permission denied` | User home directory `/home/minhdangia` was `700`, preventing unprivileged hypervisor user `libvirt-qemu` (UID 952) from traversing to pool | Applied POSIX ACLs: `setfacl -m u:libvirt-qemu:rx /home/minhdangia` and `setfacl -R -m u:libvirt-qemu:rwx ~/libvirt-pool`. |
| **3** | `couldn't retrieve IP address of domain ... context deadline exceeded` (5 min timeout) | Cloud-init did not bring up DHCP by default, and `wait_for_lease = true` hung polling dnsmasq | Injected Netplan v2 configuration assigning deterministic static IPs (`192.168.122.101`, `.102`) and disabled `wait_for_lease`. |
| **4** | `tailscale status: Logged out` & 100% packet loss to `100.116.4.96` | Host machine was unauthenticated to the private Tailscale network | Authenticated host using `sudo tailscale up`, assigning host Tailscale IP `100.116.163.48`. |
| **5** | `Connection refused (errno 111)` on ports 9000 & 9870 | Remote HDFS/Spark services were not yet started on the master server | Master services were started by operator, opening RPC 9000, Web UI 9870, RPC 7077, and Web UI 8082. |
| **6** | `Write error - write (28: No space left on device)` during APT package install | Direct volume copy retained original 2.2 GB base cloud image size | Re-architected storage using `base_volume_id` with `size = 21474836480` (20 GB), giving 18 GB free space per VM. |
| **7** | `curl: (6) Could not resolve host` inside VMs for outbound WAN access | Arch/CachyOS `iptables-nft` dropped VM outbound WAN NAT traffic over bridge | Deployed an SSH reverse tunnel forward proxy on host (`8888`), enabling reliable APT operations inside the VMs. |
| **8** | Ambiguous `TS_IP` binding worker to master address | Legacy configurations used single `TS_IP` for both destination and bind address | Adopted `MASTER_TS_IP` (`100.116.4.96`) and `NODE_TS_IP` (`192.168.122.10x`) architecture from master commit. |

---

## 7. Next Steps: Service Deployment & Cluster Joining

1. **Docker Image Transfer:** Export custom-built images containing native compression libraries (`usth-hdfs-local:hadoop-3.5.0` and `usth-cloudandbigdata:spark-4.2.1`) from the Master server to `worker-1` and `worker-2`.
2. **Generate Worker XML Configurations:**
   On each worker, set `MASTER_TS_IP=100.116.4.96` in `hdfs/.env` and execute:
   ```bash
   bash hdfs/generate-conf.sh
   ```
3. **Start Services:**
   - Launch HDFS DataNode on `worker-1` and `worker-2`:
     ```bash
     NODE_TS_IP=192.168.122.101 docker compose -f hdfs/compose-worker.yaml up -d
     NODE_TS_IP=192.168.122.102 docker compose -f hdfs/compose-worker.yaml up -d
     ```
   - Launch Spark Worker on `worker-1` and `worker-2`:
     ```bash
     NODE_TS_IP=192.168.122.101 docker compose -f spark/compose-spark-worker.yaml up -d
     NODE_TS_IP=192.168.122.102 docker compose -f spark/compose-spark-worker.yaml up -d
     ```
4. **Cluster Validation:**
   - Verify HDFS NameNode reports **3 Live DataNodes** (Master + Worker 1 + Worker 2) at `http://100.116.4.96:9870`.
   - Verify Spark Master reports **2 Alive Workers** with 2 total cores and 1024 MB total memory at `http://100.116.4.96:8082`.
