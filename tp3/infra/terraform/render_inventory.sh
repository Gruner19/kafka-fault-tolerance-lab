#!/usr/bin/env bash
# Gera o inventário Ansible a partir das IPs criadas pelo Terraform.
#
# Uso:
#   render_inventory.sh <priv1,priv2,priv3> <pub1,pub2,pub3> <mongodb_version>
set -euo pipefail

PRIV_CSV="${1:?faltam IPs privadas}"
PUB_CSV="${2:?faltam IPs públicas}"
MONGO_VERSION="${3:-8.0}"

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
INV_DIR="${ROOT}/ansible/inventories"
mkdir -p "${INV_DIR}"

IFS=',' read -r -a PRIV <<< "${PRIV_CSV}"
IFS=',' read -r -a PUB <<< "${PUB_CSV}"

if [[ ${#PRIV[@]} -ne 3 || ${#PUB[@]} -ne 3 ]]; then
  echo "ERRO: esperadas 3 IPs privadas e 3 públicas" >&2
  exit 1
fi

cat > "${INV_DIR}/hosts.yml" <<EOF
# Inventário gerado por terraform/render_inventory.sh.
all:
  vars:
    ansible_user: ubuntu
    ansible_ssh_private_key_file: "{{ lookup('env', 'SSH_PRIVATE_KEY') }}"
    ansible_ssh_common_args: "-o StrictHostKeyChecking=no"
    ansible_python_interpreter: /usr/bin/python3
    mongodb_version: "${MONGO_VERSION}"
    mongodb_replset: "rs0"
    mongodb_port: 27017
  children:
    mongodb:
      hosts:
        mongo-1:
          ansible_host: "${PUB[0]}"
          private_ip: "${PRIV[0]}"
        mongo-2:
          ansible_host: "${PUB[1]}"
          private_ip: "${PRIV[1]}"
        mongo-3:
          ansible_host: "${PUB[2]}"
          private_ip: "${PRIV[2]}"
EOF

echo "Inventário escrito em ${INV_DIR}/hosts.yml"
