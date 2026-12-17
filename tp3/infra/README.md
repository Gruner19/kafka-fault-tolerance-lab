# Infraestrutura opcional: 3 VMs com um mongod por VM (opção A)

O caminho **executado e reproduzível** da entrega é o Docker local:

```bash
tp3/scripts/up_mongo.sh
.venv/bin/python tp3/scripts/init_mongo.py
```

Este diretório prepara a mesma topologia em **3 VMs AWS**, uma por membro do
replica set, para demonstrar tolerância à queda de um host inteiro. O contrato
continua `w:"majority"`, `j:true`, `readConcern:"majority"` e N=3 (maioria 2).
Não é necessário para a correção do TP; é evidência complementar.

## 1. Provisionar

```bash
cd tp3/infra/terraform
terraform init
terraform apply \
  -var ssh_pubkey_path="$HOME/.ssh/tp3.pem.pub" \
  -var ssh_admin_cidr="SEU_IP/32" \
  -var mongodb_client_cidr="10.0.0.0/16"   # VPC onde roda o harness
```

O apply cria:

- 3 instâncias `t3.medium` (ajustável em `instance_type`);
- security group com 27017 liberado apenas para o próprio cluster e para o
  CIDR do harness; SSH apenas do IP do administrador;
- inventário Ansible em `tp3/infra/ansible/inventories/hosts.yml`;
- outputs `mongodb_private_ips`, `store_uri_private` e `tunnels`.

## 2. Configurar MongoDB

```bash
cd tp3/infra/ansible
SSH_PRIVATE_KEY="$HOME/.ssh/tp3.pem" ansible-playbook -i inventories/hosts.yml site.yml
```

O playbook instala MongoDB 8.0, configura `replication.replSetName=rs0`,
`bindIp` privado, keyfile interno gerado no controlador (não versionado),
desabilita restart automático do systemd (para o laboratório de falhas) e
inicia o replica set com os três membros.

## 3. Apontar o harness para as VMs

Na VM do harness (ou na máquina com acesso à VPC):

```bash
export TP3_MANAGE_MONGO=0
export TP3_STORE_URI='mongodb://IP1:27017,IP2:27017,IP3:27017/?replicaSet=rs0'
export TP3_BOOTSTRAP='IP_KAFKA_1:9092,IP_KAFKA_2:9092,IP_KAFKA_3:9092'

.venv/bin/python tp3/src/harness/run_experiment.py \
  --scenario tp3/src/harness/scenarios/E0-baseline-majority.yaml \
  --out tp3/output --repetitions 3
```

`TP3_MANAGE_MONGO=0` impede o harness de tentar `docker start` nas VMs. O
`FailureController` local usa Docker; para as VMs, os cenários equivalentes
podem ser injetados com `systemctl` (a matriz entregue foi executada no Docker
local):

```bash
# E2/E5: parar/pausar um secundário
ssh ubuntu@IP2 'sudo systemctl stop mongod'          # queda limpa
ssh ubuntu@IP2 'sudo systemctl kill -s SIGSTOP mongod'  # pausa
ssh ubuntu@IP2 'sudo systemctl kill -s SIGCONT mongod'  # retomada

# E3/E4/E6/E8/E9: matar o primário
ssh ubuntu@PRIMARY 'sudo systemctl kill -s SIGKILL mongod'
ssh ubuntu@PRIMARY 'sudo systemctl start mongod'

# E7: perder quórum (dois membros)
ssh ubuntu@IP2 'sudo systemctl stop mongod'
ssh ubuntu@IP3 'sudo systemctl stop mongod'
```

O serviço tem `Restart=no` para que o membro permaneça caído até o comando de
recuperação, exatamente como o `docker kill` local sem `restart: unless-stopped`.

## 4. Monitoramento das VMs

Use `tp3/monitoring/prometheus.vms.yml.example` como base: um job
`mongodb_exporter` por VM (porta 9216) e o exporter da aplicação (`9219`). O
dashboard `tp3/monitoring/grafana/dashboards/tp3-store.json` é o mesmo.

## 5. Segurança e custos

- Não abra 27017 para `0.0.0.0/0`.
- O keyfile é gerado em `/tmp/tp3-mongodb-keyfile` no controlador; para
  produção, use Ansible Vault e habilite `security.authorization`.
- Destrua os recursos ao terminar: `terraform destroy` com as mesmas variáveis.
- A matriz local não depende de AWS; não há credenciais no repositório.
