locals {
  admin_public_key = trimspace(file(pathexpand(var.ssh_public_key_path)))
  ci_public_key = (
    var.ci_ssh_public_key_path == ""
    ? ""
    : trimspace(file(pathexpand(var.ci_ssh_public_key_path)))
  )
  admin_authorized_key = (
    length(var.ssh_allowed_cidrs) > 0
    ? format("from=\"%s\" %s", join(",", var.ssh_allowed_cidrs), local.admin_public_key)
    : local.admin_public_key
  )
  ci_authorized_key = (
    local.ci_public_key == ""
    ? ""
    : format("restrict,command=\"/usr/local/lib/streamhouse/ssh-gate\" %s", local.ci_public_key)
  )
  systemd_dir = "${path.module}/../../deploy/systemd"
  ssh_gate    = "${path.module}/../../deploy/ssh/ssh-gate.sh"
}

resource "hcloud_ssh_key" "admin" {
  name       = "${var.name}-admin"
  public_key = local.admin_public_key
}

resource "hcloud_primary_ip" "ipv4" {
  name              = "${var.name}-ipv4"
  type              = "ipv4"
  location          = var.location
  auto_delete       = false
  delete_protection = true
}

resource "hcloud_primary_ip" "ipv6" {
  name              = "${var.name}-ipv6"
  type              = "ipv6"
  location          = var.location
  auto_delete       = false
  delete_protection = true
}

resource "hcloud_firewall" "web" {
  name = "${var.name}-web"

  rule {
    direction  = "in"
    protocol   = "tcp"
    port       = "22"
    source_ips = ["0.0.0.0/0", "::/0"]
  }

  rule {
    direction  = "in"
    protocol   = "tcp"
    port       = "80"
    source_ips = ["0.0.0.0/0", "::/0"]
  }

  rule {
    direction  = "in"
    protocol   = "tcp"
    port       = "443"
    source_ips = ["0.0.0.0/0", "::/0"]
  }

  rule {
    direction  = "in"
    protocol   = "icmp"
    source_ips = ["0.0.0.0/0", "::/0"]
  }
}

resource "hcloud_server" "app" {
  name        = var.name
  server_type = var.server_type
  image       = var.image
  location    = var.location
  backups     = var.enable_backups
  ssh_keys    = [hcloud_ssh_key.admin.id]
  firewall_ids = [
    hcloud_firewall.web.id,
  ]

  public_net {
    ipv4_enabled = true
    ipv4         = hcloud_primary_ip.ipv4.id
    ipv6_enabled = true
    ipv6         = hcloud_primary_ip.ipv6.id
  }

  user_data = templatefile("${path.module}/cloud-init.yaml.tftpl", {
    admin_authorized_key  = local.admin_authorized_key
    ci_authorized_key     = local.ci_authorized_key
    docker_version        = var.docker_version
    backup_service        = indent(6, file("${local.systemd_dir}/streamhouse-backup.service"))
    backup_timer          = indent(6, file("${local.systemd_dir}/streamhouse-backup.timer"))
    backup_failed_service = indent(6, file("${local.systemd_dir}/streamhouse-backup-failed.service"))
    ssh_gate              = indent(6, file(local.ssh_gate))
  })

  delete_protection = true

  rebuild_protection = true

  lifecycle {
    ignore_changes = [ssh_keys, user_data]
  }
}

check "arm64_images" {
  assert {
    condition     = !startswith(var.server_type, "cax")
    error_message = "Las imágenes publicadas en v0.1.0 son solo linux/amd64; cax31 requiere imágenes multiarquitectura."
  }
}
