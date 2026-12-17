variable "region" {
  description = "Região AWS"
  type        = string
  default     = "us-east-1"
}

variable "name_prefix" {
  description = "Prefixo dos recursos"
  type        = string
  default     = "tp3-store"
}

variable "ssh_pubkey_path" {
  description = "Caminho da chave pública SSH injetada nas VMs"
  type        = string
}

variable "ssh_admin_cidr" {
  description = "CIDR autorizado a acessar SSH (sua IP, nunca 0.0.0.0/0)"
  type        = string
}

variable "mongodb_client_cidr" {
  description = "CIDR do host do harness/monitor (acessa 27017, 22 e exporters)"
  type        = string
}

variable "instance_type" {
  description = "Tipo das VMs MongoDB"
  type        = string
  default     = "t3.medium"
}

variable "disk_gb" {
  description = "Tamanho do disco de dados/raiz de cada VM"
  type        = number
  default     = 20
}

variable "ubuntu_codename" {
  description = "Codename da Ubuntu LTS (ex.: jammy = 22.04, noble = 24.04)"
  type        = string
  default     = "jammy"
}

variable "ubuntu_version" {
  description = "Versão da Ubuntu LTS usada no filtro do AMI"
  type        = string
  default     = "22.04"
}

variable "mongodb_version" {
  description = "Série do MongoDB instalada pelo Ansible"
  type        = string
  default     = "8.0"
}

variable "private_key_file" {
  description = "Chave privada usada nos comandos de túnel exibidos nos outputs"
  type        = string
  default     = "~/.ssh/id_rsa"
}
