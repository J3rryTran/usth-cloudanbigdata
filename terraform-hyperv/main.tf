terraform {
  required_version = ">= 1.5.0"

  required_providers {
    hyperv = {
      source  = "taliesins/hyperv"
      version = "~> 1.2.1"
    }
    archive = {
      source  = "hashicorp/archive"
      version = "~> 2.4"
    }
  }
}

provider "hyperv" {
  host     = var.hyperv_host
  port     = var.hyperv_port
  https    = var.hyperv_https
  insecure = true
  use_ntlm = var.hyperv_use_ntlm
  user     = var.hyperv_user
  password = var.hyperv_password
  timeout  = "60s"
}

# Package NoCloud cloud-init seed files (user-data, meta-data, network-config)
data "archive_file" "cloud_init" {
  type        = "zip"
  output_path = "${path.module}/cloud-init.zip"

  source {
    content = templatefile("${path.module}/cloud_init.cfg.tftpl", {
      hostname           = var.vm_name
      ssh_public_key     = trimspace(var.ssh_public_key)
      ubuntu_passwd      = var.ubuntu_password
      tailscale_auth_key = trimspace(var.tailscale_auth_key)
    })
    filename = "user-data"
  }

  source {
    content = templatefile("${path.module}/meta-data.tftpl", {
      instance_id = var.vm_name
      hostname    = var.vm_name
    })
    filename = "meta-data"
  }

  source {
    content  = file("${path.module}/network-config.tftpl")
    filename = "network-config"
  }
}

# Create cidata ISO for cloud-init NoCloud datasource
resource "hyperv_iso_image" "cidata" {
  volume_name               = "CIDATA"
  source_zip_file_path      = abspath(data.archive_file.cloud_init.output_path)
  source_zip_file_path_hash = data.archive_file.cloud_init.output_sha
  destination_iso_file_path = "${var.vm_dir}\\${var.vm_name}\\${var.vm_name}-cidata.iso"
  iso_media_type            = "dvdplusrw_duallayer"
  iso_file_system_type      = "iso9660|joliet"
}

# Worker OS disk cloned and expanded from the Ubuntu 22.04 base VHDX
resource "hyperv_vhd" "worker_disk" {
  path   = "${var.vm_dir}\\${var.vm_name}\\${var.vm_name}.vhdx"
  source = var.base_vhdx_path
  size   = var.disk_size
}

# Generation 2 Ubuntu 22.04 worker VM
resource "hyperv_machine_instance" "worker" {
  name                   = var.vm_name
  generation             = 2
  processor_count        = var.vcpu
  dynamic_memory         = true
  memory_startup_bytes   = var.memory_startup_mb * 1024 * 1024
  memory_minimum_bytes   = var.memory_min_mb * 1024 * 1024
  memory_maximum_bytes   = var.memory_mb * 1024 * 1024
  state                  = "Running"
  automatic_start_action = "StartIfRunning"
  automatic_stop_action  = "Save"
  smart_paging_file_path = var.vm_dir
  snapshot_file_location = var.vm_dir

  vm_firmware {
    enable_secure_boot   = "On"
    secure_boot_template = "MicrosoftUEFICertificateAuthority"

    boot_order {
      boot_type           = "HardDiskDrive"
      controller_number   = "0"
      controller_location = "0"
    }

    boot_order {
      boot_type           = "DVDDrive"
      controller_number   = "0"
      controller_location = "1"
    }
  }

  hard_disk_drives {
    controller_type     = "Scsi"
    controller_number   = 0
    controller_location = 0
    path                = hyperv_vhd.worker_disk.path
  }

  dvd_drives {
    controller_number   = 0
    controller_location = 1
    path                = hyperv_iso_image.cidata.destination_iso_file_path
  }

  network_adaptors {
    name         = "Network Adapter"
    switch_name  = var.switch_name
    is_legacy    = false
    wait_for_ips = false
  }

  integration_services = {
    "Guest Service Interface" = true
    "Heartbeat"               = true
    "Key-Value Pair Exchange" = true
    "Shutdown"                = true
    "Time Synchronization"    = true
    "VSS"                     = true
  }
}

output "vm_name" {
  value = hyperv_machine_instance.worker.name
}

output "vhdx_path" {
  value = hyperv_vhd.worker_disk.path
}
