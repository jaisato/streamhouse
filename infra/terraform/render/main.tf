# Render offline de cloud-init.yaml.tftpl sin proveedores para validar el esquema con cloud-init.
terraform {
  required_version = ">= 1.9"
}

locals {
  systemd_dir = "${path.module}/../../../deploy/systemd"
  ssh_gate    = "${path.module}/../../../deploy/ssh/ssh-gate.sh"
}

output "user_data" {
  description = "Rendered cloud-init configuration with sample Ed25519 keys for schema validation."
  value = templatefile("${path.module}/../cloud-init.yaml.tftpl", {
    admin_authorized_key  = "from=\"203.0.113.0/24\" ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAISampleAdminKey0000000000000000000000000 admin"
    ci_authorized_key     = "restrict,command=\"/usr/local/lib/streamhouse/ssh-gate\" ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAISampleCiKey0000000000000000000000000000 ci"
    docker_version        = "5:29.9.3-1~ubuntu.24.04~noble"
    backup_service        = indent(6, file("${local.systemd_dir}/streamhouse-backup.service"))
    backup_timer          = indent(6, file("${local.systemd_dir}/streamhouse-backup.timer"))
    backup_failed_service = indent(6, file("${local.systemd_dir}/streamhouse-backup-failed.service"))
    ssh_gate              = indent(6, file(local.ssh_gate))
  })
}
