# Tạo 1 Worker VM trên Windows 11 Pro bằng Terraform + Hyper-V

Thư mục này dùng provider [`taliesins/hyperv`](https://registry.terraform.io/providers/taliesins/hyperv/latest) để tạo **1 VM Ubuntu 22.04 LTS** trên Windows Hyper-V (không cần WSL), bám sát thông số trong [docs/vm_setup_report.md](../docs/vm_setup_report.md) với **2 GB RAM** (`2048 MiB`), `2 vCPU`, `20 GB` disk.

---

## 1. Điều kiện tiên quyết trên Windows

1. **Dùng Terraform bản `windows_amd64` (64-bit):**
   - Provider `taliesins/hyperv` **không phát hành bản `windows_386`**.
   - Hãy tải `terraform_*_windows_amd64.zip` tại <https://developer.hashicorp.com/terraform/install>, giải nén và cập nhật `PATH` (thay cho `D:\terraform_1.17.2_windows_386`).
   - Kiểm tra `terraform version` phải hiện `on windows_amd64`.

2. **Bật WinRM (chạy PowerShell bằng quyền Administrator):**
   ```powershell
   winrm quickconfig -q
   Set-WSManInstance WinRM/Config/Service -ValueSet @{AllowUnencrypted = $true}
   Set-WSManInstance WinRM/Config/Service/Auth -ValueSet @{Basic = $true}
   Set-Item WSMan:\localhost\Client\TrustedHosts -Value "*" -Force
   ```
   Kiểm tra lại switch Hyper-V đang có:
   ```powershell
   Get-VMSwitch
   ```
   Mặc định Windows 11 Pro có sẵn `Default Switch` (có NAT ra Internet).

3. **Tải Ubuntu 22.04 Cloud Image và chuyển sang `.vhdx`:**
   ```powershell
   New-Item -ItemType Directory -Force -Path D:\HyperV\images, D:\HyperV\usth-worker | Out-Null
   curl.exe -L -o D:\HyperV\images\jammy-server-cloudimg-amd64.img `
     https://cloud-images.ubuntu.com/jammy/current/jammy-server-cloudimg-amd64.img
   ```
   Convert `.img` sang `.vhdx` bằng Docker Desktop (đã có sẵn trên máy bạn, không cần cài thêm tool):
   ```powershell
   docker run --rm -v D:\HyperV\images:/work alpine sh -c `
     "apk add --no-cache qemu-img && qemu-img convert -f qcow2 -O vhdx -o subformat=dynamic /work/jammy-server-cloudimg-amd64.img /work/jammy-server-cloudimg-amd64.vhdx"
   ```

---

## 2. Tạo VM bằng Terraform

```powershell
cd terraform-hyperv
Copy-Item terraform.tfvars.example terraform.tfvars
# Mở terraform.tfvars để điền hyperv_user, hyperv_password, ssh_public_key (nếu có)

terraform init
terraform plan
terraform apply
```

Lấy IP LAN của VM mới (chạy trong PowerShell Admin sau khi VM boot xong ~30–60 giây):
```powershell
(Get-VMNetworkAdapter -VMName worker-3).IPAddresses
```

SSH vào VM:
```powershell
ssh ubuntu@<IP_CỦA_VM>
```

---

## 3. Cài Worker & Kết nối Master qua Tailnet (bên trong VM)

> Thay `<MASTER_TS_IP>` bằng IP Tailscale của Master đang host cluster (ví dụ `100.116.4.96` hoặc IP Tailscale của node Master bạn đang dùng).

1. **Cài Tailscale bên trong VM và join cùng Tailnet với Master:**
   ```bash
   curl -fsSL https://tailscale.com/install.sh | sudo sh
   sudo tailscale up --hostname=$(hostname)
   tailscale ip -4
   tailscale ping <MASTER_TS_IP>
   ```

2. **Cài Docker Engine & Docker Compose v2:**
   ```bash
   curl -fsSL https://get.docker.com | sudo sh
   sudo usermod -aG docker $USER
   newgrp docker
   ```

3. **Clone repo, tạo thư mục Spark & giới hạn cgroup:**
   ```bash
   git clone https://github.com/<your-repo>/usth-cloudanbigdata.git ~/usth-cloudanbigdata
   cd ~/usth-cloudanbigdata
   sudo mkdir -p /data/spark/local /data/spark/work
   sudo install -m 644 usthcluster.slice /etc/systemd/system/usthcluster.slice
   sudo systemctl daemon-reload && sudo systemctl start usthcluster.slice
   ```

4. **Cấu hình `hdfs/.env` và sinh cấu hình Hadoop:**
   ```bash
   printf "MASTER_TS_IP=<MASTER_TS_IP>\nNODE_TS_IP=%s\nHDFS_REPLICATION=2\nUSTH_CGROUP_PARENT=usthcluster.slice\n" "$(tailscale ip -4)" > hdfs/.env
   bash hdfs/generate-conf.sh
   ```

5. **Lưu ý riêng cho VM 2 GB RAM:**
   Trong `spark/compose-spark-worker.yaml`, `mem_limit` mặc định là `1536m` cộng với `512m` của HDFS DataNode = `2048m` (bằng toàn bộ RAM của VM). Hãy hạ `mem_limit` và `memswap_limit` của `spark-worker` xuống `1024m` (hoặc `1152m`) để hệ điều hành Ubuntu không bị OOM.

6. **Build image và khởi động Worker:**
   *(Đặt sẵn bộ `spark-4.2.1-bin-hadoop3/` vào `spark/lib/spark-4.2.1-bin-hadoop3/` theo [spark/README.md](../spark/README.md).)*
   ```bash
   docker build -t usth-hdfs-local:hadoop-3.5.0 hdfs
   docker build -t usth-cloudandbigdata:spark-4.2.1 spark

   docker compose --env-file hdfs/.env -f hdfs/compose-worker.yaml up -d --no-build
   docker compose --env-file hdfs/.env -f spark/compose-spark-worker.yaml up -d --no-build
   ```

7. **Kiểm tra trên Master:**
   - HDFS NameNode UI: `http://<MASTER_TS_IP>:9870` → xuất hiện Live DataNode mang IP `NODE_TS_IP`.
   - Spark Master UI: `http://<MASTER_TS_IP>:8082` → xuất hiện Worker trạng thái `ALIVE`.
