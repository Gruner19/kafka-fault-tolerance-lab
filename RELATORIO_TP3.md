# Relatório TP3 — Cluster Store MongoDB replicado + Cluster Sync

**Disciplina:** BCC362 — Sistemas Distribuídos  
**Entrega:** TP3 — família de falhas F2 (Store)  
**Trilha:** B1 — MongoDB replica set  
**Data:** dezembro/2026

## Resumo executivo

O TP3 estende o TP2 mantendo o Cluster Sync (Kafka, protocolo B6, 5 processos) e
substituindo a seção crítica simulada por um **Cluster Store MongoDB** com três
réplicas de dados. O Store guarda o recurso `R` em um único documento e aplica
cada pedido com uma atualização atômica idempotente, filtrada por
`request_id`. O contrato de confirmação é `w:"majority"`, `j:true`,
`readConcern:"majority"` e `readPreference:"primary"`: com N=3, um pedido só é
confirmado depois que 2 dos 3 membros têm a escrita.

Foram executados no **Docker local** 10 cenários × 3 repetições (E0–E9),
cobrindo os três momentos de F2 (repouso, em voo e propagação), perda de quórum e a comparação
`w:majority` versus `w:1`. O verificador V1–V9 classificou cada pedido contra o
histórico final de `R`. Os 30 `meta.json` registram o laptop como host,
Kafka `localhost:9092` e MongoDB em `127.0.0.1`; o manifesto confirma 30/30
verificações aprovadas. Os resultados mostram:

- **0 efeitos duplicados** em todos os cenários;
- **0 confirmados perdidos** com `w:majority`;
- perda confirmada observável em **E9** (`w:1` + rollback forçado), como
  projetado: **84** confirmados perdidos no total (28, 30 e 26 nas três
  repetições);
- **E4** forçou 5 reenvios do mesmo `request_id` por run (15 no total) com
  timeout de 2 s; o cache do nó e o filtro atômico de `R` absorveram todos sem
  duplo incremento;
- **E7** produziu de forma espontânea o resultado desconhecido: em cada run, um
  pedido recebeu `STORE_RESULT: UNKNOWN`, o cliente reenviou o mesmo rid e o
  Store respondeu `DUPLICATE` via `lookup_duplicate`, com um único efeito;
- o probe integrado `store_fault_probe.py` confirmou deduplicação sequencial,
  deduplicação concorrente (8 threads) e `UNKNOWN` sem efeito seguido de retry
  aplicado uma única vez;
- indisponibilidade e recuperação mensuradas por cenário;
- convergência dos três membros ao final de cada run.

A infraestrutura de monitoramento AWS foi verificada separadamente: os três
targets MongoDB e o target da aplicação estavam `UP`, e o endpoint da aplicação
reportou `counter=50`, `history=50` e os três membros saudáveis. Isso não
constitui evidência de que E0–E9 ou `store_fault_probe.py` tenham sido
executados nas VMs. Não há `tp3/evidencias/aws-vm/` nesta cópia do repositório;
por isso, as tabelas deste relatório são exclusivamente resultados Docker.

Na validação deste checkout, `.venv/bin/python -m pytest tp3/tests -q` passou
com 23 testes; esse resultado é separado dos 30 runs de cenários arquivados.

<!-- RESUMO_NUMEROS:START -->
- **30 runs**, **30/30 PASS** (10 cenários × 3 repetições).
- **0 efeitos duplicados** em todos os runs.
- **0 confirmados perdidos** nos cenários `w:majority` (21 runs).
- **84 confirmados perdidos** nos cenários `w:1` (9 runs); E9 por repetição: 28, 30, 26.
- Reenvios: cliente 18, Store 3; aplicados sem confirmação 0, não aplicados 0, desconhecidos 0.
<!-- RESUMO_NUMEROS:END -->

## 1. Contexto e objetivo

O TP2 demonstrou a exclusão mútua do Cluster Sync sobre um log Kafka
totalmente ordenado, mas a seção crítica era um `sleep`. O TP3 exige que o
efeito do pedido seja durável e replicado. A pergunta central deixa de ser
apenas "quem entra na seção crítica?" e passa a ser:

> Quando o Store falha, o que o cliente pode afirmar que foi confirmado, e o
> que acontece com os pedidos em voo, repetidos ou confirmados antes da falha?

O objetivo é construir, medir e verificar esse contrato, não apenas "levantar
um replica set".

## 2. Arquitetura e decisões

### 2.1 Componentes

| Componente | Papel | Configuração |
|---|---|---|
| 5 clientes | carga e reenvio | 10 pedidos cada; mesmo rid no retry |
| 5 nós Sync | B6 + seção crítica | `capacity=1`; Store real |
| Kafka 3.7.2 | log ordenado do B6 | 1 partição por run; RF=1 por cenário |
| MongoDB 8.0 | fonte de verdade | 3 membros com dados; `rs0` |
| 4 VMs EC2 (`us-east-2`) | topologia existente e monitoramento observado | 3 VMs com Kafka do TP1 + `mongod`; 1 VM `monitor`; matriz AWS sem evidência arquivada |
| Observador | exclusão mútua | `max_active`, `overlaps` |
| Verificador | V1–V9 | compara logs e histórico de R |

### 2.2 Por que B1 (MongoDB)

MongoDB oferece replica set nativo, eleição automática, oplog, write/read
concern e um driver que descobre o primário. Isso permite implementar o
contrato sem construir consenso do zero e sem introduzir um arbiter (que não
armazenaria `R`). A alternativa de um Store próprio exigiria reimplementar
replicação, eleição e recuperação, deslocando o foco do TP.

### 2.3 N=3, sem arbiter

Os três membros armazenam `R`. A maioria é 2. A queda de um membro preserva a
maioria; a queda de dois a perde. Um arbiter não contaria como réplica de dados
e não satisfaria o requisito de "ao menos 3 réplicas de R".

### 2.4 Contrato

| Parâmetro | Valor | Justificativa |
|---|---|---|
| `w` | `"majority"` | 2 de 3 membros |
| `j` | `true` | journal no primário |
| `readConcern` | `"majority"` | leitura não vê dados que podem ser revertidos |
| `readPreference` | `"primary"` | leitura/escrita no primário |
| `retryWrites` | `false` | o cliente controla o rid e o resultado desconhecido |
| `wtimeout` | 5 s (3 s em E4/E6/E7) | não esperar indefinidamente |

O `COMMITTED` do cliente só é emitido depois que o nó recebe o documento
atualizado do `find_one_and_update` com esse write concern. Timeout ou erro
não são tratados como rejeição: o nó consulta `R` por `request_id` e, se não
houver confirmação, devolve `UNKNOWN`; o cliente decide reenviar.

### 2.5 Topologia AWS e estado observado

A topologia existente reutiliza quatro VMs EC2 do TP1:

- **3 VMs de dados (`kafka-1..3`)**: a topologia observada corresponde aos
  brokers Kafka do TP1 e três membros MongoDB do `rs0` (N=3, sem arbiter). O
  Ansible do projeto configura MongoDB 8.0, `replication.replSetName=rs0`,
  `bindIp=127.0.0.1,<IP_PRIVADA>`,
  `enableTestCommands=1` (para o `failCommand` de E4), `Restart=no` (para que
  um membro morto permaneça caído), `TimeoutStopSec=1` (equivalente ao
  `docker stop -t 1`, para o `systemctl stop` não atrasar a janela de falha de
  E7/E9) e `mongodb_cache_gb=0.5` para dividir a VM de 4 GB com o Kafka.
- **4ª VM (`monitor`)**: executa Prometheus/Grafana do TP1 e o exporter da
  aplicação; o endpoint e os três membros foram verificados por métricas. É o
  host designado para executar o harness Python 3.12 (5 nós Sync, 5 clientes,
  observador e verificador), mas a matriz AWS não está comprovada nesta cópia.
  O Store é acessado por IPs privados e Kafka usa
  `kafka-1:9092,kafka-2:9092,kafka-3:9092`.
- **Modo de falhas documentado**: `TP3_FAILURE_MODE=ssh`,
  `TP3_MANAGE_MONGO=0`, `TP3_SSH_USER=ubuntu` e agent forwarding (`ssh -A`).
  O controlador pode executar `systemctl stop/kill/start mongod` via SSH e
  registrar cada ação em `failures.jsonl`; não há esses logs de uma execução
  AWS arquivados neste repositório.
- **Rede/segurança**: a configuração do laboratório usa regras self-SG para
  TCP `27017` e `9216`; SSH e Kafka seguem a configuração do TP1. O cluster de
  laboratório não usa autenticação de cliente, apenas restrição de rede.

Os detalhes de configuração e o procedimento de execução estão em
`tp3/infra/README.md`. A verificação AWS reportada confirma a coleta de métricas
do replica set e da aplicação, mas não confirma a execução do preflight, da
matriz E0–E9 ou do probe remoto. Como os metadados arquivados identificam
exclusivamente o host local e loopback, não se atribuem resultados experimentais
às VMs. Para validar a matriz na infraestrutura real, execute os comandos do
guia e colete os resultados em `tp3/evidencias/aws-vm/`.

## 3. Modelo de dados e deduplicação

### 3.1 Documento R

```json
{
  "_id": "R",
  "counter": 50,
  "version": 50,
  "history": [
    {
      "request_id": "c1-0001",
      "client_id": "c1",
      "sequence": 1,
      "sync_node": "sync-1",
      "sync_offset": 12,
      "attempt": 1,
      "applied_at": "2026-12-09T01:00:00.000Z"
    }
  ],
  "updated_at": "2026-12-09T01:00:00.000Z"
}
```

`counter`, `version` e `len(history)` devem ser iguais. O histórico é a
evidência primária: o verificador compara os `request_id` do histórico com os
`COMMITTED` dos clientes.

### 3.2 Operação atômica

```python
doc = collection.find_one_and_update(
    {"_id": "R", "history.request_id": {"$ne": request_id}},
    {
        "$inc": {"counter": 1, "version": 1},
        "$push": {"history": entry},
        "$set": {"updated_at": now},
    },
    return_document=ReturnDocument.AFTER,
)
```

Se `doc is None`, o rid já está no histórico (ou `R` não existe). O Store faz
`lookup` com `readConcern:"majority"`; se encontrar, devolve `DUPLICATE`; se
não, tenta recriar `R` e repetir dentro do deadline. O filtro e o incremento
são uma única operação no primário, portanto dois reenvios concorrentes do
mesmo rid não podem incrementar duas vezes.

### 3.3 Idempotência no nó

Além do Store, o nó mantém um cache `completed`/`inflight` por `request_id`.
Isso evita publicar dois `ACQUIRE` para o mesmo pedido quando o cliente reenvia
após timeout. O cache é uma otimização; a garantia final é o filtro atômico no
Store.

## 4. Metodologia experimental

### 4.1 Carga

- 5 clientes, 10 pedidos cada, 50 pedidos por run.
- `request_id = c<cliente>-<sequência>`; o reenvio preserva o rid.
- `capacity=1` no B6; o observador registra `max_active` e `overlaps`.
- Think time maior nos cenários de falha (`0.6–1.1 s`) para que a injeção
  ocorra **durante** a carga, não depois dela.

### 4.2 Injeção

O `FailureController` roda em uma thread separada, espera um número mínimo de
`COMMITTED`, tira um snapshot dos três membros e injeta a falha. As ações são
registradas em `failures.jsonl` com timestamp. Implementação dos hooks:

| Ação | Docker local | SSH/systemd (VMs) |
|---|---|---|
| kill | `docker kill --signal=SIGKILL` | `sudo systemctl kill -s SIGKILL mongod` |
| stop | `docker stop -t 1` | `sudo systemctl stop mongod` |
| pause | `docker pause` | `sudo systemctl kill -s SIGSTOP mongod` |
| start | `docker start` | `sudo systemctl reset-failed mongod; sudo systemctl start mongod` |
| unpause | `docker unpause` | `sudo systemctl kill -s SIGCONT mongod` |
| failpoint | `configureFailPoint` (`failCommand`) | `configureFailPoint` via PyMongo `directConnection=true` no primário |

Os containers **não** têm `restart: unless-stopped` e o `mongod` das VMs é
configurado com `Restart=no` no systemd; um kill deixa o membro caído até o
`start` explícito. O modo SSH do `FailureController` mapeia os hosts do
`TP3_STORE_URI` para IPs privadas e pode usar agent forwarding (`ssh -A`).
Esses são mecanismos implementados/documentados; a execução da matriz AWS não
está comprovada por uma evidência de run neste repositório.

### 4.3 Repetições e sementes

Cada cenário tem 3 repetições; a semente é `seed + repetição`. Os clientes e
nós derivam sementes por SHA-256, então a carga é reproduzível e não depende do
`hash()` aleatório do Python.

### 4.4 Métricas

- indisponibilidade: injeção → primeiro `COMMITTED` posterior;
- recuperação: injeção → convergência dos três membros;
- latência mediana/p95 do cliente, do Store e de espera na fila;
- confirmados, reenvios do cliente/Store, duplicados, perdidos, não aplicados,
  desconhecidos;
- termo antes/depois e convergência.

## 5. Resultados

Os números abaixo resumem as três repetições por cenário da execução Docker
local, arquivada em `tp3/evidencias/`. O `manifest.json` registra 30 runs em 10
cenários, todos aprovados; os metadados apontam para Kafka `localhost:9092` e
MongoDB `127.0.0.1`. Ainda não há relatório ou agregado de uma execução AWS
arquivado neste repositório.

<!-- TABELA_RESULTADOS:START -->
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
<!-- TABELA_RESULTADOS:END -->

### 5.1 Leitura por cenário

<!-- LEITURA_CENARIOS:START -->
- **E0** — 3/3 PASS; 50/50 confirmados por run; 0 duplicados.
- **E1** — 3/3 PASS; 50/50 confirmados por run; 0 duplicados.
- **E2** — 3/3 PASS; 50/50 confirmados por run; 0 duplicados; indisponibilidade mediana 0.07 s, recuperação 17.76 s.
- **E3** — 3/3 PASS; 50/50 confirmados por run; 0 duplicados; indisponibilidade mediana 4.82 s, recuperação 23.67 s.
- **E4** — 3/3 PASS; 50/50 confirmados por run; 0 duplicados; indisponibilidade mediana 4.46 s, recuperação 19.41 s.
- **E5** — 3/3 PASS; 50/50 confirmados por run; 0 duplicados; indisponibilidade mediana 0.18 s, recuperação 14.27 s.
- **E6** — 3/3 PASS; 50/50 confirmados por run; 0 duplicados; indisponibilidade mediana 0.67 s, recuperação 13.91 s.
- **E7** — 3/3 PASS; 50/50 confirmados por run; 0 duplicados; indisponibilidade mediana 31.01 s, recuperação 43.34 s.
- **E8** — 3/3 PASS; 50/50 confirmados por run; 0 duplicados; nenhuma perda confirmada nesta amostra.
- **E9** — 3/3 PASS; 50/50 confirmados por run; 0 duplicados; **84 confirmado(s) perdido(s)** (por repetição: 28, 30, 26).
<!-- LEITURA_CENARIOS:END -->

### 5.2 Prova integrada de deduplicação e resultado desconhecido

A matriz e o probe cobrem caminhos complementares da idempotência:

- **E4 (cliente → nó):** com `client_response_timeout_s: 2.0`, o cliente
  desiste enquanto a escrita está bloqueada, registra `ATTEMPT` e reenvia o
  mesmo `request_id`. O nó já tinha o pedido em andamento e devolve o mesmo
  `Future` (`CACHE_HIT:inflight`; em alguns casos `CACHE_HIT:completed`). Os 5
  reenvios por run não geraram segundo `STORE_ATTEMPT` nem segundo incremento.
- **E7 (nó → Store):** após a perda de quórum, um pedido recebe `UNKNOWN` do
  Store (o deadline de retry expira sem confirmação). O cliente reenvia o mesmo
  rid e o Store encontra o efeito já aplicado com `readConcern:"majority"`,
  respondendo `DUPLICATE` com `resolved_by=lookup_duplicate`. O histórico de `R`
  tem uma única entrada para o rid.
- **Probe (`tp3/scripts/store_fault_probe.py`)** exercita o Store diretamente em
  `tp3_probe` (banco removido ao final):

| Prova | Resultado observado |
|---|---|
| mesmo rid 2× sequencial | `APPLIED`, `DUPLICATE`; `counter=1`, `history_count=1` |
| 8 threads, mesmo rid | 1 `APPLIED`, 7 `DUPLICATE`; `counter=1`, `history_count=1` |
| `failCommand` persistente até o deadline | 1ª chamada `UNKNOWN`, `counter=0`; retry do mesmo rid → `APPLIED`, `counter=1` |

O resultado completo fica em `tp3/output/store_fault_probe.json` e
`tp3/evidencias/store_fault_probe.json`.

## 6. Análise da família F2

### 6.1 F2.1 — falhas em repouso

**E2 (secundário).** A maioria 2/3 permanece; não há eleição. O cliente pode
ver um pequeno atraso, mas não perde pedidos. O membro morto volta e converge.

**E3 (primário).** O primário cai; os dois secundários elegem um novo primário.
O driver recebe `NotWritablePrimary`/erro de seleção, reconsulta a topologia e
reconecta. O nó repete a escrita dentro do próprio deadline (consultando `R`
por rid quando há erro); o cliente não precisou reenviar em E3. O tempo de
indisponibilidade é maior que em E2 e o termo aumenta.

### 6.2 F2.2 — falha em voo

**E4.** Um `failCommand` bloqueia a próxima escrita por 30 s; o controlador
mata o primário enquanto a escrita está em voo. O cliente usa timeout de 2 s:
ele registra `ATTEMPT`, fecha a conexão e reenvia o **mesmo** `request_id`.
Como o nó ainda está processando o pedido, o reenvio encontra o `Future` em
andamento (`CACHE_HIT:inflight`, às vezes `CACHE_HIT:completed`) e recebe o
mesmo resultado, sem um segundo `STORE_ATTEMPT`. O nó consulta `R` por rid
quando a escrita falha e continua o retry até o novo primário; o resultado
final é 50/50 `COMMITTED`, 0 duplicados e 5 reenvios de cliente por run (15 no
total). O `wtimeout` de 3 s limita cada tentativa de escrita.

### 6.3 F2.3 — falha na propagação

**E5.** Um secundário é pausado durante a carga. O primário continua com a
maioria (ele + o outro secundário). Ao retomar, o secundário aplica o oplog e
converge. Não há eleição.

**E6.** O primário é pausado e morto no meio da escrita. A eleição ocorre e o
nó repete a escrita no novo primário dentro do deadline (sem reenvio de cliente
nesta amostra). Com `majority`, não houve perda confirmada; o novo primário
contém as escritas confirmadas.

### 6.4 Perda de quórum (E7)

Dois secundários são parados. O primário perde a maioria e não consegue
confirmar novas escritas; o cliente vê latência alta/timeout. A janela é
verificada por V6: **nenhum `COMMITTED` do cliente entre o último stop e o
primeiro start**. Quando os membros voltam, o primário (ou um novo) retoma e os
clientes concluem os pedidos pendentes.

Em cada uma das três repetições, um pedido caiu na janela sem maioria e o Store
devolveu `UNKNOWN` após esgotar o deadline de retry (3 tentativas internas sem
confirmação). O cliente reenviou o mesmo rid; o Store encontrou o efeito já
aplicado no histórico de `R` com `readConcern:"majority"` e respondeu
`DUPLICATE` (`resolved_by=lookup_duplicate`). O total final foi 49 `APPLIED` +
1 `DUPLICATE` no nó, 50/50 confirmados no cliente e 0 efeitos duplicados: o
caminho de resultado desconhecido e a deduplicação no caminho de atualização de
`R` foram exercitados de ponta a ponta.

### 6.5 `w:1` e rollback (E1/E8/E9)

`w:1` confirma assim que o primário grava, sem esperar maioria. Em E1 (sem
falha), a latência é menor. Em E8 (queda do primário), a perda é possível, mas
não garantida: nas três repetições observadas o primário já tinha replicado e
não houve perda confirmada. Em E9, a janela é forçada:

1. os dois secundários são parados;
2. o primário aceita escritas `w:1` sem replicar;
3. o primário é morto;
4. os secundários sobem e elegem um novo primário sem essas escritas;
5. o primário antigo volta e faz rollback.

O resultado é `CONFIRMED_BUT_MISSING > 0`: o cliente recebeu `COMMITTED`, mas o
efeito não está no histórico final. O verificador exige essa perda em E9; ela
não é um bug, é a demonstração do custo de `w:1`.

## 7. Verificação e evidências

O verificador roda depois que todos os processos encerraram, para não ler logs
parciais. Ele produz `verification.json` com:

- V1: `max_active <= capacity` e `overlaps == 0`;
- V2: todo pedido tem `COMMITTED` ou `GAVE_UP`; sem duplicata de confirmação;
- V3: `counter == version == len(history)`, sem efeito duplicado;
- V4: contrato (WC/journal/RC) e `store_status` em `APPLIED`/`DUPLICATE`;
- V5: convergência e mesmos `request_id` nos três membros;
- V6: em E7, nenhum `COMMITTED` na janela sem maioria;
- V7: troca de primário e termo não decrescente;
- V8: ações de injeção registradas;
- V9: `majority` sem perda; `w:1` pode perder; E9 exige perda.

Na evidência Docker local, a classificação por `request_id` compara o histórico
final de `R` com os logs dos clientes e do nó. As classes são `APPLIED_ONCE_CONFIRMED`,
`APPLIED_ONCE_UNCONFIRMED`, `NOT_APPLIED`, `CONFIRMED_BUT_MISSING`,
`DUPLICATE_EFFECT`, `UNKNOWN` e `UNEXPECTED_EFFECT`. A versão compacta e
versionada de cada run (`verification.json`, `summary.json`, `failures.jsonl`,
`logs.tar.gz`) e os agregados ficam em duas árvores:

- `tp3/evidencias/`: execução Docker local (30 runs e agregados);
- `tp3/evidencias/aws-vm/`: ainda não existe; a matriz AWS e o probe remoto
  precisam ser executados e coletados antes de relatar resultados experimentais
  das VMs.

A evidência Docker versionada não depende de `tp3/output/`, que é ignorado pelo
git.

## 8. Monitoramento

Além da evidência por run, o TP3 sobe:

- Prometheus (`:9090`), Grafana (`:3000`) e três `mongodb_exporter`
  (`:9216`, `:9217`, `:9218`);
- exporter da aplicação (`:9219`), que lê `R` e a topologia e expõe
  `tp3_store_*`;
- dashboard provisionado `TP3 — Cluster Store MongoDB (F2)` (UID `tp3-store`).

O dashboard exibe as séries disponíveis para disponibilidade e para o Store.
Uma fotografia das consultas locais pode ser salva com
`tp3/scripts/monitor_snapshot.sh`; `tp3/evidencias/monitoring.md` é um snapshot
histórico local, não a telemetria atual da AWS.

Na verificação AWS reportada em 17/12/2026, Prometheus e Grafana estavam
saudáveis; `up{job="mongodb"}` retornou 1 para os três membros e
`up{job="tp3-store"}` retornou 1 para `localhost:9219`. O exporter da aplicação
reportou `tp3_store_up=1`, `tp3_store_counter=50`, `tp3_store_history=50` e
saúde 1 para cada membro. O `mongodb_exporter` observado expôs `mongodb_up`.
O dashboard remoto `tp3-store` tinha 15 painéis (versão 3), e a datasource UID
`PBFA97CFB590B2093` respondeu `OK`. Isso verifica o caminho de métricas, mas
não substitui logs de harness, snapshots e `verification.json` de uma matriz
AWS.

## 9. Reprodutibilidade

```bash
tp3/scripts/up_mongo.sh
.venv/bin/python tp3/scripts/init_mongo.py
.venv/bin/python -m pytest tp3/tests -q
tp3/scripts/run_matrix.sh
```

A matriz gera `tp3/output/<cenário>/<run_id>/` com logs, snapshots,
`verification.json` e `summary.json`; o agregador gera `aggregate.csv` e
`report.md`. As versões estão em `tp3/README.md` e em `meta.json` de cada run.

Procedimento para executar a matriz nas 4 VMs AWS (ainda sem resultado
arquivado nesta versão):

```bash
# Controlador: inventário local (gitignored) com IPs público/privado
cd tp3/infra/ansible
SSH_PRIVATE_KEY="$HOME/.ssh/chave.pem" ansible-playbook -i inventories/hosts.yml site.yml

# VM monitor (via ssh -A): dependências fixadas e testes
cd ~/SIS_DISTRIBUIDOS
python3 -m venv .venv && .venv/bin/pip install -r tp3/requirements.txt
.venv/bin/python -m pytest tp3/tests -q

# VM monitor: ambiente e execução
export TP3_MANAGE_MONGO=0 TP3_FAILURE_MODE=ssh TP3_SSH_USER=ubuntu
unset TP3_SSH_KEY
export TP3_STORE_URI='mongodb://<priv1>:27017,<priv2>:27017,<priv3>:27017/?replicaSet=rs0'
export TP3_BOOTSTRAP='kafka-1:9092,kafka-2:9092,kafka-3:9092'
export TP3_OUT="$HOME/tp3-aws/output-aws"
.venv/bin/python tp3/src/harness/run_experiment.py \
  --scenario tp3/src/harness/scenarios/E0-baseline-majority.yaml --preflight
TP3_REPS=3 tp3/scripts/run_matrix.sh
PYTHONPATH=tp3/src .venv/bin/python tp3/scripts/store_fault_probe.py \
  --uri "$TP3_STORE_URI" --out "$TP3_OUT/store_fault_probe.json"
```

A infraestrutura de 4 VMs AWS (3 `mongod` + `monitor`) está em `tp3/infra/`,
com Terraform/Ansible para provisionamento do zero e guia de reutilização das
VMs do TP1; ela não contém credenciais. Para afirmar resultados experimentais
AWS, execute o procedimento acima, valide todos os runs e adicione a evidência
compacta em `tp3/evidencias/aws-vm/`.

## 10. Limitações

- N=3; não cobre a perda de dois membros com maioria (N=5).
- No Docker local o Kafka tem 1 nó. A topologia AWS dispõe dos 3 brokers do
  TP1; a matriz TP3 nessas VMs ainda não está arquivada (o TP2 já cobriu RF=3
  no Cluster Sync).
- `enableTestCommands=1` é exclusivo do laboratório.
- Os mongod usam cache de 0.25 GB no host local e 0.5 GB nas VMs
  co-localizadas com o Kafka.
- A ordem entre processos usa `ts_utc`; as latências usam `mono_ns` por
  processo, evitando misturar relógios.
- Latências absolutas variam entre Docker local e VMs reais (rede, disco e
  eleição); os invariantes de verificação (V1–V9) são os mesmos.

## 11. Conclusão

O Store replicado mantém `R` consistente, idempotente e convergente. Com
`w:majority`, a queda de um membro não produz perda confirmada; a perda de
quórum bloqueia novas confirmações, como esperado. A deduplicação no caminho de
atualização impede duplo incremento mesmo com reenvios. `w:1` é mais barato,
mas não sobrevive a uma janela sem replicação; E9 torna essa perda observável e
mensurável. O verificador, o agregador e o dashboard tornam o resultado
auditável e reproduzível.

## Apêndice A — Comandos

```bash
# Store local
tp3/scripts/up_mongo.sh
.venv/bin/python tp3/scripts/init_mongo.py
.venv/bin/python tp3/scripts/probe_store.py

# Um cenário
tp3/scripts/run_scenario.sh E9-w1-forced-rollback 3

# Matriz completa
tp3/scripts/run_matrix.sh

# Verificação/agregação
tp3/scripts/verify_all.sh
.venv/bin/python tp3/src/harness/aggregate.py --out tp3/output

# Monitoramento
tp3/scripts/monitor_up.sh
tp3/scripts/monitor_snapshot.sh
tp3/scripts/monitor_down.sh
```

## Apêndice B — Versões

| Componente | Versão |
|---|---|
| MongoDB | 8.0.38 (imagem local) · 8.0 apt (VMs) |
| PyMongo | 4.20.2 |
| confluent-kafka | 2.15.1 |
| Kafka | 3.7.2 (3 brokers do TP1 nas VMs) |
| Python | 3.14.4 (host local) · 3.12.3 (VM `monitor`) |
| Prometheus | 3.1.0 |
| Grafana | 11.4.0 |
| mongodb_exporter | 0.43.0 |
