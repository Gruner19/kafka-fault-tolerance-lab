# TP3 — Cluster Store MongoDB replicado + Cluster Sync (BCC362)

Extensão do TP2: o Cluster Sync (Kafka, protocolo B6) continua responsável pela
exclusão mútua distribuída; o `sleep` que simulava a seção crítica foi
substituído por um **Cluster Store MongoDB** com 3 réplicas de dados. O Store é
a fonte de verdade do recurso `R` e o único lugar onde os pedidos são
efetivamente aplicados.

- **Trilha:** B1 — MongoDB replica set.
- **Família de falhas:** F2 — Store.
- **Contrato:** `w:"majority"`, `j:true`, `readConcern:"majority"`,
  `readPreference:"primary"`; com N=3 a confirmação exige **2 de 3** membros.
- **Deduplicação:** atômica no caminho de atualização de `R`, por
  `request_id = (client_id, secuencia)`.
- **Evidência da matriz:** 10 cenários × 3 repetições no Docker local,
  arquivadas em `tp3/evidencias/` (30/30 PASS). O `meta.json` registra
  `localhost:9092` e MongoDB em `127.0.0.1`; estes números não são resultados
  de uma execução AWS.
- **Estado AWS:** Prometheus, Grafana, os exporters e o dashboard foram
  verificados na VM `monitor`; a matriz E0–E9 ainda não tem evidência AWS
  arquivada neste repositório. A ausência de `tp3/evidencias/aws-vm/` é
  intencional até que os runs sejam executados e coletados.
- **Infra das VMs:** `tp3/infra/` (Terraform + Ansible + guia de reutilização
  das VMs do TP1); a injeção de falhas via SSH/systemd usa
  `TP3_FAILURE_MODE=ssh`.

## 1. Arquitetura

```
 cliente c1..c5               5 nós Sync (B6)                 MongoDB rs0
 ┌──────────────┐   TCP    ┌──────────────────────┐  findOneAndUpdate  ┌─────────────┐
 │ 10–50 pedidos│ ───────► │ ACQUIRE/RELEASE Kafka│ ─────────────────► │ R (1 doc)   │
 │ mesmo rid no │          │ seção crítica local  │  w:majority,j:true │ 27017       │
 │ reenvio      │ ◄─────── │ COMMITTED só após ACK│ ◄───────────────── │ 27018/27019 │
 └──────────────┘          └──────────────────────┘                    └─────────────┘
        │                            │                                      │
        └──────── JSONL ─────────────┴──────── snapshots/verificação ───────┘
```

O cliente envia um pedido ao nó Sync; o nó adquire a seção crítica pelo log
Kafka (B6), aplica no Store e só então responde `COMMITTED`. Se a resposta não
chegar, o cliente reenvia o **mesmo** `request_id`; o Store reconhece o
duplicado e não incrementa `R` duas vezes.

## 2. Contrato de confirmação

Um pedido só é `COMMITTED` quando o `find_one_and_update` retorna o documento
`R` após o MongoDB confirmar a escrita com:

| Parâmetro | Valor | Efeito |
|---|---|---|
| `writeConcern.w` | `"majority"` | 2 de 3 membros com dados |
| `writeConcern.j` | `true` | journal no primário |
| `readConcern` | `"majority"` | leitura só de dados majoritários |
| `readPreference` | `"primary"` | leitura/escrita no primário |
| `retryWrites` | `false` | o cliente controla o reenvio e preserva o rid |

Timeout ou erro **não** provam rejeição: o nó consulta `R` por `request_id`
antes de responder. Se não houver confirmação, o resultado é `UNKNOWN` e o
cliente decide reenviar (mesmo rid) ou desistir; o verificador classifica o
pedido como aplicado, duplicado, não aplicado ou desconhecido.

## 3. Modelo de dados e deduplicação

Um único documento `R` em `tp3.resource`:

```json
{
  "_id": "R",
  "counter": 50,
  "version": 50,
  "history": [
    {"request_id": "c1-0001", "client_id": "c1", "sequence": 1,
     "sync_node": "sync-1", "sync_offset": 12, "applied_at": "..."}
  ],
  "updated_at": "..."
}
```

A atualização é uma única operação atômica:

```python
find_one_and_update(
    {"_id": "R", "history.request_id": {"$ne": request_id}},
    {"$inc": {"counter": 1, "version": 1},
     "$push": {"history": entry},
     "$set": {"updated_at": now}},
    return_document=ReturnDocument.AFTER,
)
```

Se o filtro não casar porque o rid já existe, o Store faz `lookup` com
`readConcern:"majority"` e devolve `DUPLICATE`. Não há `read-modify-write` no
cliente, nem índice separado que possa divergir de `R`: a invariante
`counter == version == len(history)` é verificada em V3.

## 4. Estrutura

```
tp3/
├── src/
│   ├── client/client.py              # cliente com retry do mesmo rid
│   ├── sync_node/                    # nó B6 + seção crítica + Store real
│   ├── store/                        # MongoStore, modelos, hooks
│   ├── harness/                      # runtime, falhas, cenários, verificador, agregador
│   ├── monitoring/store_exporter.py  # exporter Prometheus da aplicação
│   └── common/                       # config, mensagens, JSONL, rede, relógio
├── docker/
│   ├── docker-compose.mongo.yml      # 3 mongod locais (N=3)
│   └── docker-compose.kafka-dev.yml  # Kafka KRaft de 1 nó (dev)
├── monitoring/
│   ├── docker-compose.monitoring.yml # Prometheus + Grafana + 3 exporters
│   ├── prometheus.yml
│   └── grafana/dashboards/tp3-store.json
├── infra/                            # Terraform + Ansible das VMs AWS
├── scripts/                          # up/down/reset/init/probe/run/monitor
├── tests/                            # unitários
├── evidencias/                       # execuções Docker locais + snapshot histórico
└── output/                           # evidência gerada (ignorada no git)
```

## 5. Versões

| Componente | Versão |
|---|---|
| MongoDB | `mongo:8.0.38` (imagem oficial) · 8.0 (apt) nas VMs |
| Python | 3.14.4 (host local) · 3.12.3 (VM `monitor`) (requisito ≥3.10) |
| PyMongo | 4.20.2 |
| confluent-kafka | 2.15.1 (librdkafka do pacote) |
| Kafka | 3.7.2 (KRaft, 1 nó em dev; 3 brokers do TP1 nas VMs) |
| pytest | 9.2.0 |
| Prometheus | `prom/prometheus:v3.1.0` |
| Grafana | `grafana/grafana:11.4.0` |
| mongodb_exporter | `percona/mongodb_exporter:0.43.0` |

## 6. Reprodução local

Pré-requisitos: Docker + Compose, Python ≥3.10, `curl`, `jq` (para os scripts de
monitoramento) e o Kafka de desenvolvimento.

```bash
# 1. Dependências Python (na raiz do repositório)
python3 -m venv .venv
.venv/bin/pip install -r tp3/requirements.txt

# 2. Kafka de desenvolvimento (se ainda não estiver rodando)
docker compose -f tp3/docker/docker-compose.kafka-dev.yml up -d

# 3. Cluster Store: 3 mongod + replica set rs0 + documento R
tp3/scripts/up_mongo.sh
.venv/bin/python tp3/scripts/init_mongo.py

# 4. Preflight e testes
.venv/bin/python tp3/src/harness/run_experiment.py \
  --scenario tp3/src/harness/scenarios/E0-baseline-majority.yaml --preflight
.venv/bin/python -m pytest tp3/tests -q

# 5. Fumaça (5 clientes × 10 pedidos, sem falha)
tp3/scripts/run_scenario.sh dev-smoke 1

# 6. Matriz completa E0–E9, 3 repetições + agregação
tp3/scripts/run_matrix.sh

# 7. Documentos com números e evidência compacta
.venv/bin/python tp3/scripts/render_results.py
.venv/bin/python tp3/scripts/package_evidence.py

# 8. Prova integrada de deduplicação e resultado desconhecido
PYTHONPATH=tp3/src .venv/bin/python tp3/scripts/store_fault_probe.py
```

Saídas em `tp3/output/<cenário>/<run_id>/`:

| Arquivo | Conteúdo |
|---|---|
| `meta.json` | configuração, sementes, versões, URI, tópico, estado final |
| `client-*.jsonl` | `REQUEST`, `ATTEMPT`, `COMMITTED`, `GAVE_UP` |
| `node-*.jsonl` | `ACQUIRE`, `ENTER`, `STORE_ATTEMPT`, `STORE_RESULT`, `EXIT`, `RELEASE`, `COMMITTED` |
| `failures.jsonl` | injeção, snapshots, recuperação, convergência |
| `snapshots/*.json` | estado dos 3 membros antes/depois da falha |
| `verification.json` | V1–V9 + classificação por `request_id` |
| `summary.json` | métricas resumidas do run |
| `preflight.json` | topologia, contrato, broker e tópico |
| `store_initial.json`, `store_final_snapshot.json` | estado inicial/final de R |
| `kafka_log.jsonl` | log B6 do tópico do run |

## 7. Matriz de experimentos

Cada cenário usa 5 clientes, 5 nós Sync, 10 pedidos por cliente (50 pedidos) e 3
repetições. `capacity=1` garante a exclusão mútua.

| Cenário | Falha | Momento | O que deve acontecer |
|---|---|---|---|
| **E0** | nenhuma | — | baseline `w:majority`; 50/50 confirmados, sem duplicados |
| **E1** | nenhuma | — | baseline `w:1`; compara latência, sem garantia de maioria |
| **E2** | mata 1 secundário | idle | maioria preservada; sem eleição; recuperação e convergência |
| **E3** | mata o primário | idle | eleição; driver reconecta; `COMMITTED` continua |
| **E4** | `failCommand` bloqueia escrita + kill do primário | in-flight | resultado desconhecido/retry; cliente com timeout de 2 s reenvia o mesmo rid; cache do nó absorve e não há duplo efeito |
| **E5** | pausa 1 secundário | propagação | maioria 2/3 continua; secundário retoma e converge |
| **E6** | pausa + mata o primário | mid-write | eleição e retry; sem perda confirmada com `majority` |
| **E7** | para 2 secundários | perda de quórum | nenhum `COMMITTED` novo na janela; um pedido recebe `UNKNOWN`, o cliente reenvia o mesmo rid e o Store responde `DUPLICATE` via `lookup_duplicate` |
| **E8** | mata o primário | após commits `w:1` | comparação com E3; perda possível, não garantida |
| **E9** | para 2 secundários, `w:1`, mata o primário | janela adversária | rollback observável: confirmados que somem de R |

`E9` é a demonstração forçada de que `w:1` não sobrevive a uma janela sem
replicação: os secundários são parados, o primário aceita escritas `w:1`, é
morto e os secundários elegem um novo primário sem essas escritas. O verificador
exige `loss_observed=true` para esse cenário.

## 8. Verificação V1–V9

O verificador (`tp3/src/harness/verify_run.py`) roda depois que todos os
processos encerraram e produz `verification.json`:

| Check | O que verifica |
|---|---|
| **V1** | exclusão mútua: `max_active <= capacity`, sem sobreposição |
| **V2** | completude: todo pedido tem `COMMITTED` ou `GAVE_UP`; sem duplicata de confirmação |
| **V3** | `counter == version == len(history)`, sem efeito duplicado |
| **V4** | contrato: `COMMITTED` só com `APPLIED`/`DUPLICATE`, WC/journal/RC esperados |
| **V5** | convergência dos 3 membros e mesmos `request_id` |
| **V6** | em perda de quórum, nenhum `COMMITTED` entre o último stop e o primeiro start |
| **V7** | falha de primário troca o primário e o termo não decresce |
| **V8** | as ações de injeção exigidas foram registradas (kill/stop/pause/start) |
| **V9** | `w:majority` sem confirmados perdidos; `w:1` pode perder, e E9 exige perda |

Classificação por `request_id`, comparando o histórico final de `R` com os logs
dos clientes:

- `APPLIED_ONCE_CONFIRMED` — aplicado uma vez e confirmado ao cliente;
- `APPLIED_ONCE_UNCONFIRMED` — aplicado, mas o cliente não recebeu confirmação;
- `NOT_APPLIED` — cliente desistiu e não há efeito;
- `CONFIRMED_BUT_MISSING` — cliente recebeu `COMMITTED`, mas o efeito sumiu
  (rollback `w:1`);
- `DUPLICATE_EFFECT` — o mesmo rid aparece mais de uma vez (deve ser 0);
- `UNKNOWN` / `UNEXPECTED_EFFECT` — casos de borda.

## 9. Métricas

O `summary.json` de cada run e o `aggregate.csv` consolidam:

- indisponibilidade percebida pelo cliente (injeção → primeiro `COMMITTED`);
- tempo de recuperação (injeção → convergência dos 3 membros);
- latência mediana/p95 do cliente e do Store, e espera na fila;
- pedidos confirmados, reenvios do cliente e do Store, efeitos duplicados;
- confirmados perdidos, aplicados sem confirmação, não aplicados e desconhecidos;
- termo antes/depois e convergência.

## 10. Monitoramento

Três camadas complementares:

1. **Por run (evidência forte):** JSONL, snapshots por membro, `verification.json`
   e `summary.json`. Não depende de nenhum serviço externo.
2. **Prometheus + Grafana:** 3 exporters `mongodb_exporter` (um por membro) e o
   exporter da aplicação (`tp3_store_*`), com dashboard provisionado.
3. **Agregação:** `aggregate.py` gera `aggregate.csv` e `report.md`.

Subir e derrubar:

```bash
tp3/scripts/monitor_up.sh
# Prometheus: http://localhost:9090
# Grafana:    http://localhost:3000 (admin/admin)
# Dashboard:  TP3 — Cluster Store MongoDB (F2), UID tp3-store
tp3/scripts/monitor_snapshot.sh     # salva consultas em tp3/output/monitoring-*.md
tp3/scripts/monitor_down.sh
```

`admin/admin` é apenas a credencial padrão do Grafana local de desenvolvimento;
não há credenciais reais, chaves AWS ou segredos versionados no repositório.

Métricas principais do exporter da aplicação:

| Métrica | Significado |
|---|---|
| `tp3_store_up` | 1 se `R` foi lido do primário |
| `tp3_store_counter` / `tp3_store_history` | pedidos aplicados / tamanho do histórico |
| `tp3_store_primary_writable` | há primário gravável |
| `tp3_store_repl_term` | termo de replicação |
| `tp3_store_primary_changes_total` | trocas de primário observadas |
| `tp3_store_member_state{member}` | estado de cada membro (1 PRIMARY, 2 SECONDARY, 8 DOWN) |
| `tp3_store_member_lag_seconds{member}` | lag em relação ao primário |
| `tp3_store_errors_total` | coletas sem `R` legível |

Na verificação AWS reportada em 17/12/2026, Prometheus e Grafana estavam ativos,
os três targets `mongodb` e o target `tp3-store` estavam `UP`, e o endpoint da
aplicação retornou `tp3_store_up=1`, `tp3_store_counter=50`,
`tp3_store_history=50` e saúde `1` para os três membros. O `mongodb_exporter`
observado expôs `mongodb_up`; o dashboard acompanha isso com
`up{job="mongodb"}` para mostrar conexão e disponibilidade do scrape por membro.
O dashboard remoto `tp3-store` tinha 15 painéis (versão 3) e a datasource
Prometheus UID `PBFA97CFB590B2093` estava saudável. Esses dados comprovam a
verificação de monitoramento, não a execução da matriz E0–E9 nas VMs.

A fotografia versionada em `tp3/evidencias/monitoring.md` é um snapshot local
histórico e não representa o estado AWS observado em 17/12/2026. Não a
sobrescreva como se fosse evidência da VM.

## 11. Infraestrutura e verificação em 4 VMs AWS

A topologia existente reutiliza as **4 VMs EC2** do TP1:

- `kafka-1`, `kafka-2` e `kafka-3`: broker Kafka do TP1 + `mongod` do `rs0`
  co-localizado (um membro por VM, N=3, `mongodb_cache_gb=0.5` para dividir a
  VM de 4 GB com o Kafka);
- `monitor`: VM de 8 GB sem `mongod`/Docker, designada para o harness Python
  3.12 (5 nós Sync, 5 clientes, observador, verificador), com Prometheus/Grafana
  do TP1 e exporter da aplicação; a execução da matriz nessa VM não está
  comprovada pela evidência disponível;
- Store acessado por IPs privadas
  (`mongodb://<priv1>:27017,<priv2>:27017,<priv3>:27017/?replicaSet=rs0`) e
  Kafka via `kafka-1:9092,kafka-2:9092,kafka-3:9092`;
- harness configurado para injetar falhas via SSH + `systemctl` nas VMs
  (`TP3_FAILURE_MODE=ssh`,
  `TP3_MANAGE_MONGO=0`, `TP3_SSH_USER=ubuntu`, agent forwarding `ssh -A` sem
  copiar a chave privada), incluindo `enableTestCommands=1` para o
  `failCommand` de E4, `Restart=no` para manter o membro caído e
  `TimeoutStopSec=1` para o `stop` não atrasar a janela de E7/E9; esses hooks
  ainda não foram comprovados por runs AWS arquivados;
- security group com regras self-SG para `27017` e `9216`; SSH/Kafka mantidos
  como no TP1; nenhuma credencial ou chave é versionada.

Prometheus/Grafana, os exporters e os três membros MongoDB foram observados
saudáveis no monitor. Isso não comprova que o harness executou as falhas via
SSH/systemd. Nesta cópia do repositório não há `tp3/evidencias/aws-vm/`; portanto
a matriz AWS e o probe remoto ficam **pendentes de execução/coleta**. O passo a
passo está em `tp3/infra/README.md`; o harness também aceita VMs alcançáveis via
`TP3_FAILURE_MODE=ssh`.

## 12. Resultados

Os números abaixo são da **execução Docker local** (3 repetições por cenário),
coletados e versionados em `tp3/evidencias/`. Os 30 `meta.json` registram o
host do laptop, Kafka `localhost:9092` e MongoDB em `127.0.0.1`; o manifesto
confirma 30/30 verificações aprovadas. A telemetria AWS está descrita na seção
10 e não deve ser confundida com esses resultados.

Na validação deste checkout, `.venv/bin/python -m pytest tp3/tests -q`
também passou com 23 testes.

<!-- RESULTADOS:START -->
| Cenário | Falha | WC | Runs/PASS | Confirmados | Disponibilidade | Indisp. (s) | Recup. (s) | Lat. med. (s) | p95 (s) | Reenvios cliente | Duplicados | Confirmados perdidos |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| E0 | nenhuma | majority | 3/3 | 50/50 | 1.000 | — | — | 0.077 | 0.115 | 0 | 0 | 0 |
| E1 | nenhuma | 1 | 3/3 | 50/50 | 1.000 | — | — | 0.042 | 0.080 | 0 | 0 | 0 |
| E2 | mata 1 secundário (idle) | majority | 3/3 | 50/50 | 1.000 | 0.07 | 17.76 | 0.018 | 0.077 | 0 | 0 | 0 |
| E3 | mata o primário (idle) | majority | 3/3 | 50/50 | 1.000 | 4.82 | 23.67 | 0.013 | 4.670 | 0 | 0 | 0 |
| E4 | escrita bloqueada + kill (in-flight) | majority | 3/3 | 50/50 | 1.000 | 4.46 | 19.41 | 0.024 | 5.368 | 5 | 0 | 0 |
| E5 | pausa 1 secundário (propagação) | majority | 3/3 | 50/50 | 1.000 | 0.18 | 14.27 | 0.016 | 0.107 | 0 | 0 | 0 |
| E6 | pausa + kill do primário (mid-write) | majority | 3/3 | 50/50 | 1.000 | 0.67 | 13.91 | 0.021 | 9.374 | 0 | 0 | 0 |
| E7 | perda de quórum | majority | 3/3 | 50/50 | 1.000 | 31.01 | 43.34 | 0.026 | 30.769 | 1 | 0 | 0 |
| E8 | mata o primário (w:1) | 1 | 3/3 | 50/50 | 1.000 | 5.44 | 21.94 | 0.011 | 5.404 | 0 | 0 | 0 |
| E9 | 2 secundários parados + kill (w:1) | 1 | 3/3 | 50/50 | 1.000 | 7.97 | 22.77 | 0.012 | 0.217 | 0 | 0 | 84 |
<!-- RESULTADOS:END -->

Leitura dos números:

- **30/30 runs PASS** (10 cenários × 3 repetições), com **0 efeitos duplicados**.
- **0 confirmados perdidos** nos 21 runs com `w:majority`; **84** nos 9 runs com
  `w:1`, todos em E9 (28, 30 e 26 por repetição), como exige o cenário.
- **E4** forçou o cliente a desistir antes do retry interno do nó: 5 reenvios do
  mesmo `request_id` por run (15 no total), absorvidos pelo cache do nó
  (`CACHE_HIT:inflight/completed`) e pelo filtro atômico de `R`; 0 duplicados.
- **E7** produziu o resultado desconhecido de forma espontânea: em cada run,
  um pedido recebeu `STORE_RESULT: UNKNOWN`, o cliente reenviou o mesmo rid e o
  Store devolveu `DUPLICATE` resolvido por `lookup_duplicate`, com efeito único.
- A latência p95 sobe nos cenários com eleição/quórum (E3/E4/E6/E7) e a
  indisponibilidade acompanha a janela sem primário ou sem maioria; o Store
  mediano permanece na casa de 6–15 ms nos pedidos concluídos.

### 12.1 Prova integrada de deduplicação e `UNKNOWN`

Além da matriz, `tp3/scripts/store_fault_probe.py` exercita o Store em um banco
separado (`tp3_probe`, removido ao final) e grava
`tp3/output/store_fault_probe.json`:

| Prova | Resultado |
|---|---|
| mesmo rid aplicado 2× em sequência | `APPLIED`, `DUPLICATE`; `counter=1`, `history=1` |
| 8 threads aplicando o mesmo rid | 1 `APPLIED`, 7 `DUPLICATE`; `counter=1`, `history=1` |
| `failCommand` persistente até o deadline | 1ª chamada `UNKNOWN` sem efeito; após remover o failpoint, retry do mesmo rid → `APPLIED` uma única vez |

O probe usa `enableTestCommands=1` do laboratório e falha com código ≠ 0 se
qualquer uma das três provas não passar. Em E4 e E7, a mesma garantia aparece
de ponta a ponta nos logs do cliente, do nó e do Store.

## 13. Decisões, limitações e riscos

- **N=3 com dados, sem arbiter.** Um arbiter não armazenaria `R` e não contaria
  para o requisito de 3 réplicas de dados. A maioria é 2/3.
- **`w:1` é comparação, não garantia.** E1/E8/E9 mostram o custo da confirmação
  fraca; E9 força o rollback para tornar a perda observável.
- **`retryWrites=false` de propósito.** O cliente controla o reenvio e preserva
  o `request_id`; habilitar retry automático do driver esconderia o contrato.
- **Kafka.** No Docker local o Kafka de desenvolvimento tem 1 nó; nas VMs AWS
  foram usados os 3 brokers do TP1, com tópico RF=1 por cenário para isolar o
  Store. O foco do TP3 é o Store; o protocolo B6 e os 5 nós são os mesmos do
  TP2.
- **`enableTestCommands=1` apenas no laboratório.** Necessário para o
  `failCommand` de E4; não seria usado em produção.
- **Relógios.** Latências usam `mono_ns` por processo; a ordenação entre
  processos usa `ts_utc` e os snapshots do Store.
- **Limite de recursos.** Os 3 mongod usam `wiredTigerCacheSizeGB=0.25` no host
  local; nas VMs co-localizadas com Kafka o inventário usa 0.5 GB.
- **Sem credenciais no repositório.** Nem o Docker local nem as VMs de
  laboratório usam senha de cliente; nas VMs o security group tem regras
  self-SG para 27017/9216 (SSH permaneceu como no TP1). Em produção, restringir
  SSH e habilitar usuários, `security.authorization`, keyfile interno e TLS.

## 14. Entregáveis

| Entregável | Onde |
|---|---|
| Código do Store, Sync, cliente e harness | `tp3/src/` |
| Configuração do replica set | `tp3/docker/docker-compose.mongo.yml`, `tp3/scripts/init_mongo.py` |
| Scripts de carga e falhas | `tp3/scripts/`, `tp3/src/harness/failure_controller.py`, `scenarios/` |
| Hooks de falha | `tp3/src/store/hooks.py`, `failure_controller.py` |
| Logs e snapshots | `tp3/output/<cenário>/<run_id>/` (completo) e `tp3/evidencias/` (execuções Docker locais, compacto e versionado) |
| Verificador | `tp3/src/harness/verify_run.py` |
| Agregador | `tp3/src/harness/aggregate.py` |
| Prova de dedup/UNKNOWN | `tp3/scripts/store_fault_probe.py` |
| Monitoramento | `tp3/monitoring/`, `tp3/src/monitoring/store_exporter.py` |
| Infra 4 VMs AWS (3 mongod + monitor) | `tp3/infra/` |
| Relatório | `tp3/RELATORIO_TP3.md`, `tp3/evidencias/report.md`, `tp3/output/report.md` (gerado localmente) |
| Slides | `tp3/slides/TP3_APRESENTACAO.md` |

## 15. Solução de problemas

- **`MongoDB sem primário`**: `tp3/scripts/up_mongo.sh` e
  `.venv/bin/python tp3/scripts/init_mongo.py`; confira
  `docker ps` e `mongosh --port 27017 --eval 'rs.status()'`.
- **`verificação falhou em V8`**: o `failures.jsonl` não registrou a ação
  esperada; veja se o container existe (`TP3_CONTAINER_*`) e se o Docker
  respondeu.
- **`E9` sem perda**: confirme que os containers **não** têm
  `restart: unless-stopped`; o kill precisa deixar o primário caído até o
  `start` explícito.
- **Grafana reiniciando**: use os volumes nomeados do compose; não monte
  `./data/grafana` como root.
- **Kafka**: `docker compose -f tp3/docker/docker-compose.kafka-dev.yml up -d`;
  o tópico de cada run é criado e apagado pelo harness.
