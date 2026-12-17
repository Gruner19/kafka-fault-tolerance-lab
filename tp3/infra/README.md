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

O harness (`run_experiment.py` + 5 nós Sync + 5 clientes + Kafka) **não roda
dentro dos mongod**: ele precisa de um 4º host na mesma VPC/rede (ou de uma
máquina com VPN/rota para as IPs privadas). Para VMs locais (Multipass,
VirtualBox, libvirt), o próprio host onde o harness roda já consegue alcançar as
VMs.

## 0. Pré-requisitos

- Conta AWS com credenciais configuradas (`aws configure` ou variáveis
  `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY`/`AWS_SESSION_TOKEN`) — nada disso
  vai para o repositório;
- Terraform >= 1.5 e Ansible >= 2.15 no controlador;
- par de chaves SSH: `~/.ssh/tp3.pem` e `~/.ssh/tp3.pem.pub`;
- um 4º host (VM Ubuntu) na VPC para executar o harness, com Docker (Kafka
  local), Python 3.10+ e o repositório clonado.

## 1. Provisionar as 3 VMs

```bash
cd tp3/infra/terraform
terraform init
terraform apply \
  -var ssh_pubkey_path="$HOME/.ssh/tp3.pem.pub" \
  -var ssh_admin_cidr="SEU_IP/32" \
  -var mongodb_client_cidr="10.0.0.0/16" \
  -var private_key_file="$HOME/.ssh/tp3.pem"
```

Ajuste `mongodb_client_cidr` para o CIDR da VPC/sub-rede do host do harness
(por exemplo o CIDR da VPC ou o `/32` da 4ª VM). O apply cria:

- 3 instâncias `t3.medium` (ajustável em `instance_type`), Ubuntu
  22.04 (`ubuntu_codename=jammy`, `ubuntu_version=22.04`);
- security group com 27017 liberado apenas para o próprio cluster e para o
  CIDR do harness; SSH (22) apenas do IP do administrador e do CIDR do harness;
  9216 (monitoramento opcional) apenas do CIDR do harness;
- inventário Ansible em `tp3/infra/ansible/inventories/hosts.yml`;
- outputs `mongodb_private_ips`, `mongodb_public_ips`, `store_uri_private`,
  `tunnels` e `run_ansible`.

Anote as IPs privadas e públicas:

```bash
terraform output
```

## 2. Configurar o MongoDB com Ansible

```bash
cd tp3/infra/ansible
SSH_PRIVATE_KEY="$HOME/.ssh/tp3.pem" ansible-playbook -i inventories/hosts.yml site.yml
```

O playbook é idempotente e instala MongoDB 8.0 nas três VMs, configura
`replication.replSetName=rs0`, `bindIp=127.0.0.1,<IP_PRIVADA>`,
`setParameter.enableTestCommands=1` (necessário para o `failCommand` de E4),
desabilita restart automático do systemd (`Restart=no`, para que um membro
morto permaneça caído durante a falha), inicia o `mongod` e executa
`rs.initiate` com os três membros. Ao final ele mostra a topologia
`PRIMARY/SECONDARY/SECONDARY`.

Valide manualmente (opcional):

```bash
ssh -i ~/.ssh/tp3.pem ubuntu@IP_PUBLICA_1 \
  "mongosh --quiet --eval 'rs.status().members.forEach(m => print(m.name, m.stateStr, m.health))'"
```

## 3. Preparar o host do harness

No 4º host (na VPC, ou na máquina que enxerga as IPs privadas):

```bash
git clone <url-do-repositorio> && cd SIS_DISTRIBUIDOS
python3 -m venv .venv
.venv/bin/pip install -r tp3/requirements.txt

# Kafka local de 1 nó para o Cluster Sync (o Store fica nas 3 VMs)
docker compose -f tp3/docker/docker-compose.kafka-dev.yml up -d
```

Se o host do harness for uma VM na mesma VPC, ele já alcança as IPs privadas
(retorno de `mongodb_private_ips`). Se você rodar de fora da VPC com VPN,
use também as IPs privadas. Para VMs locais, `private_ip` no inventário é o IP
da VM na rede local.

## 4. Apontar o harness para as VMs e rodar a matriz

```bash
export TP3_MANAGE_MONGO=0
export TP3_FAILURE_MODE=ssh
export TP3_SSH_USER=ubuntu
export TP3_SSH_KEY="$HOME/.ssh/tp3.pem"
export TP3_STORE_URI='mongodb://IP_PRIV_1:27017,IP_PRIV_2:27017,IP_PRIV_3:27017/?replicaSet=rs0'
export TP3_BOOTSTRAP='localhost:9092'

# Opcional: se o harness estiver fora da VPC e o SSH for pelas IPs públicas
# export TP3_VM_PUBLIC_IPS='IP_PUB_1,IP_PUB_2,IP_PUB_3'

# Smoke test
.venv/bin/python tp3/src/harness/run_experiment.py \
  --scenario tp3/src/harness/scenarios/E0-baseline-majority.yaml \
  --out tp3/output --repetitions 1

# Matriz completa E0–E9 (3 repetições)
tp3/scripts/run_matrix.sh
```

O que cada variável faz:

| Variável | Efeito |
|---|---|
| `TP3_MANAGE_MONGO=0` | impede o harness de tentar `docker start` nas VMs |
| `TP3_FAILURE_MODE=ssh` | o `FailureController` injeta falhas via SSH + `systemctl` |
| `TP3_SSH_USER` / `TP3_SSH_KEY` | usuário e chave privada do SSH (nunca versionados) |
| `TP3_VM_PUBLIC_IPS` | mapeia os hosts do URI para IPs públicas de SSH (opcional) |
| `TP3_STORE_URI` | URI do replica set nas VMs (usada pelo Store, nós e exporter) |
| `TP3_BOOTSTRAP` | bootstrap do Kafka (local ao host do harness) |

Os comandos que o modo `ssh` executa para cada cenário (a matriz entregue foi
executada no Docker local; o modo VM é complementar):

```bash
# E2/E5/E7: parar/pausar/retomar secundários
ssh ... 'sudo systemctl stop mongod'
ssh ... 'sudo systemctl kill -s SIGSTOP mongod'
ssh ... 'sudo systemctl kill -s SIGCONT mongod'

# E3/E4/E6/E8/E9: matar o primário
ssh ... 'sudo systemctl kill -s SIGKILL mongod'
ssh ... 'sudo systemctl reset-failed mongod; sudo systemctl start mongod'
```

O serviço tem `Restart=no` para que o membro permaneça caído até o comando de
recuperação, exatamente como o `docker kill` local sem
`restart: unless-stopped`.

## 5. Usar VMs locais em vez de AWS

Não precisa de AWS para a topologia de 3 VMs. Crie três VMs Ubuntu 22.04 na
mesma rede (Multipass, VirtualBox, libvirt etc.), aponte o inventário
`tp3/infra/ansible/inventories/hosts.yml` com `ansible_host` e `private_ip`
iguais ao IP alcançável de cada VM (copie `hosts.example.yml`) e rode o mesmo
`ansible-playbook`. O host do harness (sua máquina) já está na mesma rede e
executa os passos 3 e 4. Exemplo de inventário:

```yaml
all:
  vars:
    ansible_user: ubuntu
    ansible_ssh_private_key_file: "~/.ssh/tp3.pem"
    mongodb_version: "8.0"
    mongodb_replset: "rs0"
    mongodb_port: 27017
  children:
    mongodb:
      hosts:
        mongo-1: { ansible_host: "192.168.64.11", private_ip: "192.168.64.11" }
        mongo-2: { ansible_host: "192.168.64.12", private_ip: "192.168.64.12" }
        mongo-3: { ansible_host: "192.168.64.13", private_ip: "192.168.64.13" }
```

## 6. Monitoramento das VMs

Use `tp3/monitoring/prometheus.vms.yml.example` como base: um job
`mongodb_exporter` por VM (porta 9216) e o exporter da aplicação (`9219`) no
host do harness. O dashboard `tp3/monitoring/grafana/dashboards/tp3-store.json`
é o mesmo. Como o monitoramento é complementar, o caminho já validado é o
Docker local (`tp3/scripts/monitor_up.sh`).

## 7. Segurança e custos

- Não abra 27017, 22 ou 9216 para `0.0.0.0/0`; use os CIDRs restritos.
- O cluster de laboratório roda **sem autenticação de cliente** (como o Docker
  local), protegido apenas pelo security group. Não exponha as VMs na internet;
  em produção, crie usuários com privilégio mínimo, habilite
  `security.authorization`, keyfile interno e TLS.
- Nenhuma credencial AWS, chave SSH ou senha é versionada no repositório.
- Destrua os recursos ao terminar: `terraform destroy` com as mesmas variáveis.
