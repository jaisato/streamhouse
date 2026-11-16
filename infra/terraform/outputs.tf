output "ipv4" {
  description = "Static primary IPv4 address of the server."
  value       = hcloud_primary_ip.ipv4.ip_address
}

output "ipv6" {
  description = "Primary IPv6 host address of the server."
  value       = hcloud_server.app.ipv6_address
}

output "ssh" {
  description = "SSH command for the deploy operator user."
  value       = "ssh deploy@${hcloud_primary_ip.ipv4.ip_address}"
}

output "dns_records" {
  description = "Required A and AAAA DNS records for the four public names."
  value = {
    for host in [
      var.name,
      "api.${var.name}",
      "airflow.${var.name}",
      "files.${var.name}",
      ] : host => {
      A    = hcloud_primary_ip.ipv4.ip_address
      AAAA = hcloud_server.app.ipv6_address
    }
  }
}

output "server_type" {
  description = "Provisioned Hetzner Cloud server type."
  value       = hcloud_server.app.server_type
}
