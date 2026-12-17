output "mongodb_private_ips" {
  description = "IPs privadas dos 3 mongod (usar no TP3_STORE_URI)"
  value       = aws_instance.mongodb[*].private_ip
}

output "mongodb_public_ips" {
  description = "IPs públicas para SSH/Ansible"
  value       = aws_instance.mongodb[*].public_ip
}

output "store_uri_private" {
  description = "URI do replica set para o harness rodando dentro da VPC"
  value = format(
    "mongodb://%s/?replicaSet=rs0",
    join(",", [for ip in aws_instance.mongodb[*].private_ip : "${ip}:27017"])
  )
}

output "tunnels" {
  description = "Túneis SSH para acessar mongod/Prometheus localmente"
  value = join("\n", [
    for index, ip in aws_instance.mongodb[*].public_ip :
    "ssh -L ${27100 + index}:${aws_instance.mongodb[index].private_ip}:27017 -N -i ${var.private_key_file} ubuntu@${ip}"
  ])
}

output "run_ansible" {
  description = "Próximo passo após o apply"
  value       = "cd tp3/infra/ansible && ansible-playbook -i inventories/hosts.yml site.yml"
}
