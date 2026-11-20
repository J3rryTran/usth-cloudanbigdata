terraform {
  required_providers {
    libvirt = {
      source  = "dmacvicar/libvirt"
      version = "0.7.6"
    }
  }
}

provider "libvirt" {
  uri = "qemu:///system"
}

# Base volume imported from cloud image
resource "libvirt_volume" "base_image" {
  name   = "ubuntu-base.qcow2"
  pool   = "userpool"
  source = var.image_path
  format = "qcow2"
}

# 20 GB disk for each worker backed by the base image
resource "libvirt_volume" "worker_disk" {
  for_each       = var.workers
  name           = "${each.key}.qcow2"
  pool           = "userpool"
  base_volume_id = libvirt_volume.base_image.id
  size           = each.value.disk_size # 21474836480 bytes = 20 GB
  format         = "qcow2"
}

# Cloud-init ISO disk for each worker
resource "libvirt_cloudinit_disk" "worker_cloudinit" {
  for_each       = var.workers
  name           = "${each.key}-cloudinit.iso"
  pool           = "userpool"
  user_data      = templatefile("${path.module}/cloud_init.cfg.tftpl", {
    hostname = each.key
  })
  network_config = templatefile("${path.module}/network_config.cfg.tftpl", {
    ip = each.value.ip
  })
}

# Worker Virtual Machines
resource "libvirt_domain" "worker" {
  for_each = var.workers
  name     = each.key
  memory   = each.value.memory
  vcpu     = each.value.vcpu

  disk {
    volume_id = libvirt_volume.worker_disk[each.key].id
  }

  cloudinit = libvirt_cloudinit_disk.worker_cloudinit[each.key].id

  network_interface {
    network_name = "default"
  }

  console {
    type        = "pty"
    target_port = "0"
    target_type = "serial"
  }

  graphics {
    type        = "vnc"
    listen_type = "address"
    autoport    = true
  }
}

output "worker_ips" {
  value = { for k, v in var.workers : k => v.ip }
}
