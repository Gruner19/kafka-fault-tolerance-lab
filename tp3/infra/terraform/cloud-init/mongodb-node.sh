#!/usr/bin/env bash
# cloud-init mínimo: usuário, chave SSH e pacotes básicos. O MongoDB é
# instalado pelo Ansible (idempotente e versionado).
set -euo pipefail

hostnamectl set-hostname "${hostname}"
export DEBIAN_FRONTEND=noninteractive
apt-get update -y
apt-get install -y --no-install-recommends ca-certificates curl gnupg lsb-release python3

install -d -m 700 -o ubuntu -g ubuntu /home/ubuntu/.ssh
cat >/home/ubuntu/.ssh/authorized_keys <<'KEY'
${pubkey}
KEY
chown ubuntu:ubuntu /home/ubuntu/.ssh/authorized_keys
chmod 600 /home/ubuntu/.ssh/authorized_keys

# THP desativado: recomendação operacional do MongoDB.
cat >/etc/systemd/system/disable-thp.service <<'UNIT'
[Unit]
Description=Disable transparent huge pages for MongoDB
After=multi-user.target
[Service]
Type=oneshot
ExecStart=/bin/sh -c 'echo never > /sys/kernel/mm/transparent_hugepage/enabled'
RemainAfterExit=yes
[Install]
WantedBy=multi-user.target
UNIT
systemctl daemon-reload
systemctl enable --now disable-thp.service
