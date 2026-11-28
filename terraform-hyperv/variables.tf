variable "vm_name" {
  type        = string
  description = "Hyper-V VM name and Linux hostname for the worker"
  default     = "worker-3"
}

variable "vcpu" {
  type        = number
  description = "Number of virtual CPUs (report uses 2)"
  default     = 2
}

variable "memory_mb" {
  type        = number
  description = "Maximum VM RAM in MiB (2048 MiB = 2 GB)"
  default     = 2048
}

variable "memory_startup_mb" {
  type        = number
  description = "Startup RAM in MiB for Dynamic Memory (1024 MiB boots cleanly on 8 GB hosts, scales up to memory_mb)"
  default     = 1024
}

variable "memory_min_mb" {
  type        = number
  description = "Minimum RAM in MiB for Dynamic Memory"
  default     = 512
}

variable "disk_size" {
  type        = number
  description = "Virtual disk size in bytes (report Terraform uses 20 GB = 21474836480; 60 GB recommended for full experiments)"
  default     = 21474836480
}

variable "vm_dir" {
  type        = string
  description = "Absolute Windows directory where Hyper-V stores VM disks and ISOs"
  default     = "D:\\HyperV\\usth-worker"
}

variable "base_vhdx_path" {
  type        = string
  description = "Absolute Windows path to the converted Ubuntu 22.04 cloud image VHDX"
  default     = "D:\\HyperV\\images\\jammy-server-cloudimg-amd64.vhdx"
}

variable "switch_name" {
  type        = string
  description = "Hyper-V Virtual Switch name"
  default     = "Default Switch"
}

variable "ssh_public_key" {
  type        = string
  description = "SSH public key injected into /home/ubuntu/.ssh/authorized_keys"
  default     = ""
}

variable "ubuntu_password" {
  type        = string
  description = "Initial password for user 'ubuntu' (useful for Hyper-V console fallback)"
  sensitive   = true
  default     = "ubuntu"
}

variable "tailscale_auth_key" {
  type        = string
  description = "Optional Tailscale auth key to auto-join the tailnet inside the VM via cloud-init"
  sensitive   = true
  default     = ""
}

variable "hyperv_host" {
  type        = string
  description = "Hyper-V WinRM host"
  default     = "127.0.0.1"
}

variable "hyperv_port" {
  type        = number
  description = "Hyper-V WinRM port (5985 HTTP, 5986 HTTPS)"
  default     = 5985
}

variable "hyperv_https" {
  type        = bool
  description = "Use HTTPS for WinRM"
  default     = false
}

variable "hyperv_use_ntlm" {
  type        = bool
  description = "Use NTLM authentication for WinRM"
  default     = true
}

variable "hyperv_user" {
  type        = string
  description = "Windows Administrator username for WinRM"
}

variable "hyperv_password" {
  type        = string
  description = "Windows Administrator password for WinRM"
  sensitive   = true
}
