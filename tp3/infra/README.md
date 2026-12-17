# Infraestrutura em VMs AWS — 3 mongod + 1 host de harness

O caminho **executado e reproduzível** da entrega inclui duas formas de rodar a
mesma topologia de 3 membros do `rs0`:

1. **Docker local** (`tp3/scripts/up_mongo.sh` + `init_mongo.py`): matriz E0–E9
   completa, sem depender de nuvem.
2. **4 VMs EC2** (documentado abaixo): 3 VMs com `mongod` + `kafka` co-localizado
   e uma 4ª VM (`monitor`) executando o harness (5 nós Sync, 5 clientes,
   observador e verificador), Kafka do TP1 e monitoramento.

A matriz E0–E9 foi executada nas 4 VMs reutilizadas do TP1, com injeção de
falhas real via SSH/systemd (`TP3_FAILURE_MODE=ssh`) e Store acessado pelas IPs
privadas. O contrato permanece `w:"majority"`, `j:true`,
`readConcern:"majority"`, `readPreference:"primary"` e N=3 (maioria 2). Nenhuma
credencial, chave privada ou inventário com IPs reais é versionado.

## 1. Topologia das 4 VMs (reutilização das VMs do TP1)

| VM | Serviços | Papel no TP3 |
|---|---|---|
| `kafka-1` | Kafka broker + `mongod` (`rs0`) | membro do replica set + broker B6 |
| `kafka-2` | Kafka broker + `mongod` (`rs0`) | membro do replica set + broker B6 |
| `kafka-3` | Kafka broker + `mongod` (`rs0`) | membro do replica set + broker B6 |
| `monitor` | harness Python, Prometheus, Grafana, exporters | 5 nós Sync, 5 clientes, observador, verificador e agregação |

Decisões de adaptação para reutilizar as VMs existentes:

- **Co-localização**: cada `kafka-N` roda o broker Kafka do TP1 e um `mongod`
  configurado pelo Ansible (`Replication.replSetName=rs0`,
  `bindIp=127.0.0.1,<IP_PRIVADA>`, `Restart=no`, `TimeoutStopSec=1`,
  `enableTestCommands=1`). O `TimeoutStopSec=1` equivale ao `docker stop -t 1`
  e evita que o `systemctl stop` leve ~15 s e deixe a carga terminar antes da
  janela de falha de E7/E9. O cache do WiredTiger é reduzido no inventário
  (`mongodb_cache_gb: 0.5`) para conviver com o broker Kafka em VMs de 4 GB.
- **Rede privada**: o `monitor` alcança `mongod` em `<IP_PRIVADA>:27017` e os
  brokers em `kafka-1..3:9092` (resolvidos em `/etc/hosts` do monitor). O
  security group existente foi ampliado apenas com regras self-SG para TCP
  `27017` e `9216`; SSH (22) e Kafka (9092/9093/9100) permanecem como no TP1.
- **Falhas reais**: o harness no `monitor` roda com `TP3_MANAGE_MONGO=0`,
  `TP3_FAILURE_MODE=ssh` e `TP3_SSH_USER=ubuntu`. Os comandos de falha
  (`systemctl stop/kill/start mongod`) são executados via SSH nas IPs privadas
  dos membros, usando **agent forwarding** (`ssh -A`), sem copiar a chave
  privada para as VMs.
- **MongoDB**: 8.0 instalado pelo Ansible; `monitor` não tem `mongod` nem
  Docker, apenas o venv Python com as dependências fixadas em
  `tp3/requirements.txt`.

Os IPs privados e públicos das VMs ficam somente no inventário local
`tp3/infra/ansible/inventories/hosts.yml` (ignorado pelo git). IPs públicos
mudam a cada `stop`/`start`; os privados permanecem.

## 2. Pré-requisitos

- 4 VMs Ubuntu 24.04 com o mesmo par de chaves SSH, na mesma VPC/rede;
- acesso SSH às VMs (chave privada fora do repositório) e `ssh-agent` local;
- Ansible >= 2.15 no controlador e Python 3.10+ na VM do harness;
- Kafka do TP1 ativo nos 3 brokers (ou Kafka acessível pelo `TP3_BOOTSTRAP`);
- portas privadas acessíveis entre as VMs: `27017` (MongoDB) e
  `9092/9093` (Kafka). No security group do laboratório, `27017` e `9216`
  devem aceitar origem no próprio security group (self-referencing rule).

Nada de AWS CLI, Terraform ou credenciais AWS é necessário para reutilizar as
VMs já criadas; o provisionamento do zero com Terraform/Ansible continua
disponível na seção 6.

## 3. Configurar os 3 mongod com Ansible

Copie `tp3/infra/ansible/inventories/hosts.example.yml` para
`tp3/infra/ansible/inventories/hosts.yml` (arquivo ignorado pelo git) e ajuste:

```yaml
all:
  vars:
    ansible_user: ubuntu
    ansible_ssh_private_key_file: "/caminho/para/chave.pem"
    ansible_python_interpreter: /usr/bin/python3
    mongodb_version: "8.0"
    mongodb_replset: "rs0"
    mongodb_port: 27017
    mongodb_cache_gb: 0.5
  children:
    mongodb:
      hosts:
        kafka-1:
          ansible_host: "<IP_PUBLICO_OU_ALCANCAVEL>"
          private_ip: "<IP_PRIVADO_KAFKA_1>"
        kafka-2:
          ansible_host: "<IP_PUBLICO_OU_ALCANCAVEL>"
          private_ip: "<IP_PRIVADO_KAFKA_2>"
        kafka-3:
          ansible_host: "<IP_PUBLICO_OU_ALCANCAVEL>"
          private_ip: "<IP_PRIVADO_KAFKA_3>"
```

Execute o playbook (idempotente; instala MongoDB 8.0 + mongosh, configura
`mongod.conf`, desabilita restart automático para as falhas de laboratório,
inicia `rs0` e mostra a topologia):

```bash
cd tp3/infra/ansible
SSH_PRIVATE_KEY="/caminho/para/chave.pem" \
  ansible-playbook -i inventories/hosts.yml site.yml
```

Valide a topologia em qualquer membro:

```bash
mongosh --quiet --port 27017 \
  --eval 'rs.status().members.forEach(m => print(m.name, m.stateStr, m.health))'
```

Resultado esperado: um `PRIMARY` e dois `SECONDARY` com `health=1` (o
`PRIMARY` pode variar entre execuções).

> O `enableTestCommands=1` é necessário para o `failCommand` de E4. O
> `Restart=no` no override do systemd garante que um membro morto permaneça
> caído até o comando explícito de recuperação, como no Docker local.

## 4. Preparar a VM `monitor` (harness)

Na VM `monitor` (ou no host que executa o harness):

```bash
# 1. Copiar/clonar apenas o necessário do TP3 para a VM (sem chave privada)
git clone <url-do-repositorio> ~/SIS_DISTRIBUIDOS
# ou, se já existir um diretório de trabalho, copiar tp3/ via scp/rsync

cd ~/SIS_DISTRIBUIDOS
python3 -m venv .venv
.venv/bin/pip install -r tp3/requirements.txt
.venv/bin/python -m pytest tp3/tests -q
```

No monitor, garanta a resolução dos brokers Kafka do TP1 (exemplo em
`/etc/hosts`):

```text
<IP_PRIVADO_KAFKA_1> kafka-1
<IP_PRIVADO_KAFKA_2> kafka-2
<IP_PRIVADO_KAFKA_3> kafka-3
```

Como o Kafka já está nos 3 brokers, **não** é preciso subir Kafka local nem
Docker no monitor. Configure as variáveis apontando para as IPs privadas dos
3 mongod e para o Kafka do TP1:

```bash
export TP3_MANAGE_MONGO=0
export TP3_FAILURE_MODE=ssh
export TP3_SSH_USER=ubuntu
# Deixe TP3_SSH_KEY vazio para usar o ssh-agent (recomendado com ssh -A):
unset TP3_SSH_KEY
export TP3_STORE_URI='mongodb://IP_PRIV_1:27017,IP_PRIV_2:27017,IP_PRIV_3:27017/?replicaSet=rs0'
export TP3_BOOTSTRAP='kafka-1:9092,kafka-2:9092,kafka-3:9092'
export TP3_OUT="$HOME/tp3-aws/output-aws"
```

A partir da máquina local, conecte ao monitor com encaminhamento de agente:

```bash
ssh -A ubuntu@<IP_PUBLICO_MONITOR>
```

O `FailureController` usa `ssh -o BatchMode=yes -o StrictHostKeyChecking=accept-new`
e chama `sudo -n systemctl ... mongod` nas IPs privadas; o agente encaminhado
fornece a chave sem copiá-la para o monitor. Se preferir não usar agente, passe
`TP3_SSH_KEY=/caminho/chave.pem` dentro do monitor (a chave deve estar fora do
repositório e com permissão `600`).

## 5. Executar preflight, smoke, matriz e probe no monitor

```bash
cd ~/SIS_DISTRIBUIDOS

# Preflight E0: replica set, contrato majority/journal, brokers e tópico
.venv/bin/python tp3/src/harness/run_experiment.py \
  --scenario tp3/src/harness/scenarios/E0-baseline-majority.yaml \
  --out "$TP3_OUT" --preflight

# Smoke E0 (1 repetição)
.venv/bin/python tp3/src/harness/run_experiment.py \
  --scenario tp3/src/harness/scenarios/E0-baseline-majority.yaml \
  --out "$TP3_OUT" --repetitions 1

# Matriz completa E0–E9, 3 repetições + agregação
TP3_REPS=3 tp3/scripts/run_matrix.sh

# Prova integrada de deduplicação/UNKNOWN apontando para o Store da AWS
PYTHONPATH=tp3/src .venv/bin/python tp3/scripts/store_fault_probe.py

# Opcional: reempacotar a evidência compacta localmente na VM
.venv/bin/python tp3/scripts/package_evidence.py --out "$TP3_OUT" \
  --dest "$HOME/tp3-aws/evidencias-aws"
```

O `run_matrix.sh` grava cada run em
`$TP3_OUT/<cenário>/<run_id>/`, gera `$TP3_OUT/aggregate.csv` e
`$TP3_OUT/report.md`. Baixe o resultado para o host local e copie a evidência
compacta para o repositório (sem sobrescrever a evidência Docker local):

```bash
scp -r ubuntu@<IP_PUBLICO_MONITOR>:~/tp3-aws/output-aws /tmp/opencode/tp3-output-aws
.venv/bin/python tp3/scripts/package_evidence.py \
  --out /tmp/opencode/tp3-output-aws \
  --dest tp3/evidencias/aws-vm
```

Os comandos de falha executados pelo modo SSH são:

```bash
# E2/E5/E7: parar/pausar/retomar secundários
ssh ... 'sudo systemctl stop mongod'
ssh ... 'sudo systemctl kill -s SIGSTOP mongod'
ssh ... 'sudo systemctl kill -s SIGCONT mongod'

# E3/E4/E6/E8/E9: matar o primário
ssh ... 'sudo systemctl kill -s SIGKILL mongod'
ssh ... 'sudo systemctl reset-failed mongod; sudo systemctl start mongod'
```

O `run_experiment.py` registra em `failures.jsonl` o alvo SSH real, o comando e
o código de retorno de cada ação; o verificador V8 exige o registro das ações
de injeção.

## 6. Provisionar as VMs do zero (opcional)

Se não houver VMs prévias, `tp3/infra/terraform/` cria 3 instâncias
`t3.medium` (ajustável em `instance_type`) com Ubuntu 22.04, security group
restrito, inventário Ansible e outputs com IPs privados/públicos e URI:

```bash
cd tp3/infra/terraform
terraform init
terraform apply \
  -var ssh_pubkey_path="$HOME/.ssh/tp3.pem.pub" \
  -var ssh_admin_cidr="SEU_IP/32" \
  -var mongodb_client_cidr="CIDR_DA_VPC_OU_MONITOR" \
  -var private_key_file="$HOME/.ssh/tp3.pem"
terraform output
```

Depois rode o playbook da seção 3 usando o inventário gerado em
`tp3/infra/ansible/inventories/hosts.yml`. Crie a 4ª VM (`monitor`) na mesma
VPC ou use uma máquina que enxergue as IPs privadas; nela, execute a seção 4
com `TP3_BOOTSTRAP` apontando para o Kafka disponível (se não houver Kafka do
TP1, suba o Kafka de desenvolvimento com
`docker compose -f tp3/docker/docker-compose.kafka-dev.yml up -d` e use
`TP3_BOOTSTRAP=localhost:9092`).

Ao terminar, destrua os recursos criados pelo Terraform:

```bash
terraform destroy -var ssh_pubkey_path=... -var ssh_admin_cidr=... \
  -var mongodb_client_cidr=... -var private_key_file=...
```

## 7. Usar VMs locais em vez de AWS

O mesmo Ansible e o mesmo harness funcionam com VMs locais (Multipass,
VirtualBox, libvirt etc.). Aponte cada VM do grupo `mongodb` para o IP
alcançável e copie `hosts.example.yml`; rode o playbook no controlador e
execute o harness na máquina que enxerga os membros. Nesse caso, o
`FailureController` pode usar `TP3_FAILURE_MODE=ssh` com `TP3_SSH_KEY` ou
chaves no agente, ou continuar no modo Docker local.

## 8. Monitoramento

O monitor do TP1 já possui Prometheus, Grafana e `kafka_exporter`; o TP3 pode
ser acompanhado por:

- exporter da aplicação (`tp3_store_*`, porta `9219`) no host do harness, com
  `TP3_STORE_URI` apontando para o replica set das VMs;
- `mongodb_exporter` por VM na porta `9216`, usando
  `tp3/monitoring/prometheus.vms.yml.example` como base (a regra self-SG
  `9216` já está liberada para as VMs);
- dashboard `tp3/monitoring/grafana/dashboards/tp3-store.json` (UID
  `tp3-store`).

A evidência forte por run independe do monitoramento: `verification.json`,
`summary.json`, `failures.jsonl`, snapshots e JSONL compactados em
`tp3/evidencias/aws-vm/` (execução nas VMs) e `tp3/evidencias/` (Docker local).
O caminho de monitoramento local já validado continua disponível em
`tp3/scripts/monitor_up.sh`.

## 9. Segurança e custos

- O cluster de laboratório roda **sem autenticação de cliente** (como o Docker
  local), protegido apenas pelo security group; não exponha as VMs na internet.
  Em produção, crie usuários com privilégio mínimo, habilite
  `security.authorization`, keyfile interno e TLS.
- Não abra `27017`, `9216` ou SSH para `0.0.0.0/0` em instalações novas; restrinja
  aos CIDRs/SGs do laboratório. Nas VMs do TP1, as regras self-SG para
  `27017`/`9216` foram adicionadas sem ampliar a exposição externa.
- Nenhuma credencial AWS, chave SSH ou senha é versionada no repositório; o
  inventário `hosts.yml` é local e ignorado pelo git.
- VMs EC2 em execução geram custo. Ao final da validação, pare ou destrua os
  recursos conforme combinado; `terraform destroy` remove os recursos criados
  pelo Terraform.
