# Infraestrutura AWS opcional do TP3: 3 VMs, um mongod por VM (opção A).
#
# O caminho reproduzível e efetivamente executado na entrega é o Docker local
# (`tp3/docker/docker-compose.mongo.yml`). Este Terraform existe para demonstrar
# a mesma topologia em domínios de falha separados, sem mudar o contrato nem a
# matriz E0–E9. Não é necessário para corrigir o TP.

terraform {
  required_version = ">= 1.5"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
    null = {
      source  = "hashicorp/null"
      version = "~> 3.2"
    }
  }
}

provider "aws" {
  region = var.region
}

data "aws_ami" "ubuntu" {
  most_recent = true
  owners      = ["099720109477"] # Canonical

  filter {
    name   = "name"
    values = ["ubuntu/images/hvm-ssd/ubuntu-${var.ubuntu_codename}-${var.ubuntu_version}-amd64-server-*"]
  }
  filter {
    name   = "virtualization-type"
    values = ["hvm"]
  }
}

locals {
  ssh_public_key = file(var.ssh_pubkey_path)
  mongodb_ports  = [27017]
}

resource "aws_security_group" "mongodb" {
  name_prefix = "${var.name_prefix}-mongodb-sg"
  description = "Cluster Store MongoDB: 27017 apenas para o proprio cluster e o harness"
  tags        = { Name = "${var.name_prefix}-mongodb-sg" }

  ingress {
    description = "SSH do administrador"
    from_port   = 22
    to_port     = 22
    protocol    = "tcp"
    cidr_blocks = [var.ssh_admin_cidr]
  }

  ingress {
    description = "SSH do host do harness (systemctl/coleta de logs)"
    from_port   = 22
    to_port     = 22
    protocol    = "tcp"
    cidr_blocks = [var.mongodb_client_cidr]
  }

  ingress {
    description = "MongoDB entre membros do replica set"
    from_port   = 27017
    to_port     = 27017
    protocol    = "tcp"
    self        = true
  }

  ingress {
    description = "MongoDB para a VM do harness/monitor"
    from_port   = 27017
    to_port     = 27017
    protocol    = "tcp"
    cidr_blocks = [var.mongodb_client_cidr]
  }

  ingress {
    description = "mongodb_exporter (monitoramento opcional) para o harness"
    from_port   = 9216
    to_port     = 9216
    protocol    = "tcp"
    cidr_blocks = [var.mongodb_client_cidr]
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_instance" "mongodb" {
  count         = 3
  instance_type = var.instance_type
  ami           = data.aws_ami.ubuntu.id

  vpc_security_group_ids      = [aws_security_group.mongodb.id]
  associate_public_ip_address = true

  root_block_device {
    volume_size = var.disk_gb
    volume_type = "gp3"
  }

  tags = { Name = "${var.name_prefix}-mongodb-${count.index + 1}" }

  user_data = templatefile("${path.module}/cloud-init/mongodb-node.sh", {
    hostname = "${var.name_prefix}-mongodb-${count.index + 1}"
    pubkey   = chomp(local.ssh_public_key)
  })

  lifecycle {
    ignore_changes = [ami]
  }
}

resource "null_resource" "inventory" {
  depends_on = [aws_instance.mongodb]

  triggers = {
    private_ips = join(",", aws_instance.mongodb[*].private_ip)
    public_ips  = join(",", aws_instance.mongodb[*].public_ip)
  }

  provisioner "local-exec" {
    command = join(" ", [
      "bash \"${path.module}/render_inventory.sh\"",
      join(",", aws_instance.mongodb[*].private_ip),
      join(",", aws_instance.mongodb[*].public_ip),
      var.mongodb_version,
    ])
  }
}
