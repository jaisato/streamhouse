variable "name" {
  description = "Base name for the Hetzner server, primary IPs, SSH key and firewall."
  type        = string
  default     = "streamhouse"
}

variable "server_type" {
  description = "Hetzner Cloud server type (cx53 fits the full production memory budget)."
  type        = string
  default     = "cx53"

  validation {
    condition     = contains(["cx43", "cx53", "cax31"], var.server_type)
    error_message = "server_type debe ser cx43, cx53 o cax31."
  }
}

variable "location" {
  description = "Hetzner Cloud European location."
  type        = string
  default     = "nbg1"

  validation {
    condition     = contains(["nbg1", "hel1", "fsn1"], var.location)
    error_message = "location debe ser nbg1, hel1 o fsn1."
  }
}

variable "image" {
  description = "Base OS image for the server."
  type        = string
  default     = "ubuntu-24.04"
}

variable "ssh_public_key_path" {
  description = "Path to the administrator's Ed25519 SSH public key file."
  type        = string

  validation {
    condition     = startswith(trimspace(file(pathexpand(var.ssh_public_key_path))), "ssh-ed25519 ")
    error_message = "La clave pública del administrador debe empezar por 'ssh-ed25519 '."
  }
}

variable "ci_ssh_public_key_path" {
  description = "Optional path to the CI Ed25519 SSH public key (restricted via ssh-gate)."
  type        = string
  default     = ""

  validation {
    condition = (
      var.ci_ssh_public_key_path == ""
      ? true
      : startswith(trimspace(file(pathexpand(var.ci_ssh_public_key_path))), "ssh-ed25519 ")
    )
    error_message = "La clave pública de CI debe estar vacía o empezar por 'ssh-ed25519 '."
  }
}

variable "ssh_allowed_cidrs" {
  description = "Optional CIDRs restricting the administrator SSH key via authorized_keys from=."
  type        = list(string)
  default     = []

  validation {
    condition     = alltrue([for cidr in var.ssh_allowed_cidrs : can(cidrhost(cidr, 0))])
    error_message = "Cada elemento de ssh_allowed_cidrs debe ser un bloque CIDR válido."
  }
}

variable "enable_backups" {
  description = "Enable Hetzner Cloud daily VM backups (+20% server cost)."
  type        = bool
  default     = true
}

variable "docker_version" {
  description = "Pinned docker-ce and docker-ce-cli Ubuntu 24.04 package version."
  type        = string
  default     = "5:29.9.3-1~ubuntu.24.04~noble"
}
