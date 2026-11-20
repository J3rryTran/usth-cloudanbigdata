variable "image_path" {
  type        = string
  description = "Path to downloaded cloud image"
  default     = "/home/minhdangia/VMs/images/jammy-server-cloudimg-amd64.img"
}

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
