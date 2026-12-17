# Relatório Final — TP2: Exclusão Mútua B6 sobre Kafka

**Disciplina:** BCC362 — Sistemas Distribuídos (UFOP)  
**Professor:** Joubert Lima  
**Seminário:** 09–13/11/2026  
**Entrega:** Fase 7 — Agregação, documentação e entrega  
**Linguagem dos entregáveis:** pt-BR  
**Identificadores/eventos:** inglês (código, YAML, métricas, nomes de tópico)

---

## 1. Objetivo

Implementar exclusão mútua (propriedade B6) sobre um tópico Kafka de **uma única partição**, com:

- Mínimo de 5 clientes + 5 processos de sincronização, como processos separados.
- Comunicação TCP/JSONL; sem memória compartilhada ou mutex entre nós.
- Uma partição para o tópico `R`; um consumer group por processo; fila autoriza acesso via regra local (`QueueState`).
- Sem transações Kafka nem compactação como mecanismo de lock.
- Clientes: 10–50 requisições cada; seção crítica 0,2–1,0 s; think time 1–5 s (exceto sobrescritas por cenário).
- `BEGIN`/`END` enviados ao observador via TCP; `END` com ACK antes de publicar `RELEASE`.
- Esperas medidas apenas com `mono_ns` do mesmo processo.

---

## 2. Arquitetura e componentes

```
┌─────────────┐      TCP/JSONL       ┌─────────────────────┐
│   Cliente   │◄─────────────────────│   Observador (TCP)  │
│  (5–10 nós) │                      │  BEGIN/END + ACK    │
└──────┬──────┘                      └─────────────────────┘
       │ JSONL / protocolo
       ▼
┌─────────────────────────────────────────────────────────────┐
│ Processo Sync (N nós, consumer groups distintos)           │
│ • KafkaLog: produtor (acks=all) + consumidor dedicado      │
│ • QueueState: fila privada replicada localmente            │
│ • SyncProtocol: ACQUIRE → ENTER → CS → RELEASE             │
│ • kafka_sync.py: publica ACQUIRE/RELEASE na partição 0     │
└────────────────────┬────────────────────────────────────────┘
                     │ Kafka (1 partição, RF=3, ISR=2)
                     ▼
            ┌─────────────────┐
            │ Broker Kafka 1  │  controller.quorum.voters
            │ Broker Kafka 2  │    = 1@k1:9093,2@k2:9093,
            │ Broker Kafka 3  │      3@k3:9093
            └─────────────────┘
                     │
                     ▼
            ┌─────────────────┐
            │  Monitor VM     │
            │ Prometheus 9090 │
            │ Grafana 3000    │  dashboard: kafka-tp2-envio-recepcion
            │ kafka_exporter  │
            └─────────────────┘
```

### Componentes do código (`tp2/src/`)

| Módulo | Responsabilidade |
|---|---|
| `sync_node/kafka_sync.py` | Produtor/consumidor Kafka, `QueueState`, `SyncProtocol`, lógica de mutex (K=1) e semáforo (K>1) |
| `sync_node/node.py` | Processo de nó: loop de pedidos, seção crítica, envio de `BEGIN`/`END` ao observador |
| `harness/run_experiment.py` | Orquestração de runs, criação/verificação de tópico, execução de processos, coleta de métricas |
| `harness/admin.py` | Criação explícita de tópico (1 partição), retry de metadata/configs com RF=3 |
| `harness/verify_run.py` | Verificações automáticas V1–V8 |
| `harness/aggregate.py` | Agregação de resultados em CSV e relatório Markdown |
| `scripts/select_evidence.py` | Seleção de um acesso concreto como evidência legível |

---

## 3. Decisões de design (DECISIONES.md)

- **D1:** Uma única partição Kafka como log totalmente ordenado; o broker atua como **sequenciador**.
- **D2:** Cada processo pertence a um consumer group distinto e lê a sequência completa desde o início.
- **D3:** `enable.auto.commit=false`; recepção comprovada por V5 + `kafka_log.jsonl` + `DELIVERED_DIGEST`, não por lag.
- **D4:** `acks=all`, `enable.idempotence=True`, `retries=10`, `message.timeout.ms=10000`.
- **D5:** Sem transações Kafka nem compactação como lock.
- **D6:** Semáforo (K=2, K=3) implementado como extensão separada do mutex obrigatório (K=1).
- **D7:** `TP2_KEEP_TOPIC=1` para manter o tópico após a corrida e inspecioná-lo no Grafana.
- **D8:** Retry em `describe_topic`/`describe_topic_configs` para tolerar propagação de metadata em RF=3.
- **D9:** Todas as VMs na AWS: 3 brokers + 1 `monitor` (topologia de 4 VMs, não 7).

---

## 4. O que foi avaliado (provas do sistema distribuído)

### 4.1 Cenários executados

| Cenário | Nós | Clientes | Repetições | Sincronizado | Capacidade | Think time | Descrição |
|---|---:|---:|---:|---:|---:|---|---|
| `control-no-sync` | 5 | 5 | 3 | Não | 1 | 0 | Controle: sem sincronização, deve detectar overlap |
| `normal` | 5 | 5 | 3 | Sim | 1 | 1–5 s | Carga normal, tempos da spec |
| `high-contention` | 5 | 5 | 3 | Sim | 1 | 0 s | Alta contenção, sem pausa entre pedidos |
| `uneven-load` | 5 | 5 | 3 | Sim | 1 | 1–5 s | Carga desigual entre clientes |
| `scale-10` | 10 | 10 | 2 | Sim | 1 | 1–5 s | Escala para 10 nós/clientes |
| `extension-semaphore` (K=2) | 5 | 5 | 2 | Sim | 2 | 1–5 s | Extensão: semáforo K=2 |
| `extension-semaphore-k3` (K=3) | 5 | 5 | 2 | Sim | 3 | 1–5 s | Extensão: semáforo K=3 |

Total local: **18/18 runs PASS**  
Total AWS: **14/14 runs PASS** (5 cenários obrigatórios)

### 4.2 Verificações automáticas (V1–V8)

| ID | Verificação | Resultado esperado |
|---|---|---|
| V1 | `max_active ≤ capacity` e `overlaps=0` (no control: `overlaps > 0`) | ✅ PASS |
| V2 | Todo pedido tem exatamente um `COMMITTED` no cliente e no nó | ✅ PASS |
| V3 | Nenhum `request_id` tem mais de um `ENTER` | ✅ PASS |
| V4 | Ordem dos `BEGIN` no observador = ordem crescente dos offsets de `ACQUIRE` (pulada com capacity>1) | ✅ PASS |
| V5 | Todos os nós leram a mesma sequência (SHA-256 dos offsets), `READY.start_offset=0`, despejo confere | ✅ PASS |
| V6 | Zero `INVARIANT_VIOLATION`; com K=1 todo `RELEASE` removeu a cabeça; com K>1 todo `RELEASE` dentro das K primeiras posições | ✅ PASS |
| V7 | Tópico com exatamente 1 partição | ✅ PASS |
| V8 | Espera máxima observada vs cota teórica (informativa) | ✅ PASS |

### 4.3 Comparação custo teórico vs observado

Custo teórico por entrada: **2N + 2** mensagens (N `ACQUIRE` + N `RELEASE` + 1 BEGIN + 1 END via TCP, ou equivalentemente 2 mensagens Kafka por acesso no protocolo).

| Cenário | N | Teórico (2N+2) | Observado (mensagens/entrada) |
|---|---:|---:|---:|
| normal | 5 | 12 | 12,0 |
| high-contention | 5 | 12 | 12,0 |
| uneven-load | 5 | 12 | 12,0 |
| scale-10 | 10 | 22 | 22,0 |

A coincidência é exata: o protocolo não adiciona overhead além do teórico.

---

## 5. Resultados

### 5.1 Execução na AWS (resultado principal)

**Infraestrutura:** 4 VMs (3 brokers + 1 monitor)  
- Brokers: `c7i-flex.large` (2 vCPU, 4 GB), Kafka 3.7.2 KRaft, RF=3, ISR=2, `min.insync.replicas=2`
- Monitor: `m7i-flex.large` (2 vCPU, 8 GB), Ubuntu 24.04.5, Python 3.12.3, confluent-kafka 2.15.1
- Tópicos: 1 partição, RF=3, réplicas `[1,2,3]`, ISR `[1,2,3]`, `cleanup.policy=delete`

**Resultado: 14/14 runs PASS (V1–V8)**

```
Cenário         Runs   Espera mediana   Espera máx.   msgs/entrada   Teórico
control-no-sync   3/3   0,0001 s         0,0010 s      —              —
normal            3/3   0,099 s          2,835 s       12,0           12
high-contention   3/3   2,297 s          3,487 s       12,0           12
uneven-load       3/3   0,778 s          2,947 s       12,0           12
scale-10          2/2   3,055 s          5,465 s       22,0           22
```

Evidência local: `tp2/output/remote-20261109-193128/`

### 5.2 Execução local (desenvolvimento)

Kafka de desenvolvimento (1 broker, RF=1): `tp2-kafka-dev` (docker)

**Resultado: 18/18 runs PASS**

Inclui os 5 cenários obrigatórios + extensões semáforo K=2 e K=3, com `max_active=2` e `max_active=3`, `overlaps=0`.

### 5.3 Testes unitários

| Comando | Resultado |
|---|---|
| `pytest -q` | **45 passed** |
| `compileall` | OK |
| `bash -n run_remote_tp2.sh` | OK |

### 5.4 Prova controlada com um broker fora do ar

**Objetivo:** verificar que o protocolo continua correto quando um dos três
brokers cai em plena carga, mantendo `acks=all` + `min.insync.replicas=2` sem
perda de registros e sem violação de exclusão mútua.

**Método:** `systemctl stop kafka` gracioso em **kafka-3** (VM permaneceu de pé,
IPs inalterados), disparado após o primeiro `BEGIN` do run e reiniciado ao final.
Run `normal-20261119-131112-s2026-r1-2415`, seed 2026, 5 processos de sync,
5 clientes × 10 pedidos, `TP2_KEEP_TOPIC=1`.

| Momento | ISR da partição 0 | Under-replicated | Offline partitions | Controller |
|---|---|---|---:|---:|---|
| Antes | `1,2,3` | — | 0 | 1 |
| kafka-3 parado | `1,2` | 27 | 0 | 1 |
| Após reinício | `1,2,3` | 0 | 0 | 1 |

**Resultado: 1/1 PASS (V1–V8 OK)**

| Métrica | Valor |
|---|---|
| Pedidos | 50/50 `COMMITTED` |
| Registros no log | 100 (offsets `0–99`, contíguos) |
| Entregas por nó | 100 × 5 nós, `digests_equal=true` |
| Violações (V6) | 0 |
| `ERROR` / timeout | nenhum |
| Espera (n=50) | mín. 2,3 ms · mediana 64,5 ms · máx. 2,45 s |
| Mensagens/entrada | 12,0 (teórico 12) |
| Duração | 52,5 s |

O líder permaneceu em kafka-1; com RF=3 e ISR=2 o `acks=all` continua
confirmando cada escrita. Evidência:
`tp2/output/remote-20261119-101056/output/normal/normal-20261119-131112-s2026-r1-2415/`.
Detalhes e comandos de reprodução em `tp2/README.md` §9.3.

---

## 6. Evidências

### 6.1 Grafana — envio e recepção

Dashboard importado na `monitor` (13.59.155.120):

- **Título:** Kafka TP2 - envio e recepcao
- **UID:** `kafka-tp2-envio-recepcion`
- **Arquivo:** `tp1/monitor/grafana/dashboard-tp2.json`
- **URL:** `http://localhost:3000/d/kafka-tp2-envio-recepcion/kafka-tp2-envio-e-recepcao` (via túnel SSH)

**Painéis e PromQL:**

| Painel | Consulta | O que evidencia |
|---|---|---|
| Envio: mensagens/s | `sum(rate(kafka_server_brokertopicmetrics_messagesin_total[30s]))` | Taxa de mensagens recebidas pelos brokers |
| Recepção: bytes de entrada/s | `sum(rate(kafka_server_brokertopicmetrics_bytesin_total[30s]))` | Bytes/s entrando nos brokers |
| Consumo: bytes de saída/fetch | `sum(rate(kafka_server_brokertopicmetrics_bytesout_total[30s]))` | Bytes/s entregues aos consumidores |
| Offset final do tópico | `sum(kafka_topic_partition_current_offset{topic=~"$topic"})` | Log end offset = total de registros publicados |
| Offset por partição | `kafka_topic_partition_current_offset{topic=~"$topic"}` | Offset da partição 0 |
| Membros por consumer group | `sum by (consumergroup) (kafka_consumergroup_members{...})` | Consumer groups por run |

**Validação realizada:** com `TP2_KEEP_TOPIC=1` e 6 pedidos por cliente (30 acessos), o `kafka_topic_partition_current_offset` mostrou **60** (= 2 × 30 acessos, ACQUIRE + RELEASE), confirmando a série de envio no Prometheus.

> **Aviso:** o TP2 usa `enable.auto.commit=false`; portanto `kafka_consumergroup_lag` e `kafka_consumergroup_current_offset` ficam vazios, e `kafka_consumergroup_members` pode mostrar `0`. Isso **não** significa ausência de recepção. A prova definitiva é o **V5** + `kafka_log.jsonl` + `DELIVERED_DIGEST`.

### 6.2 Evidência de acesso concreto

Arquivo: `tp2/output/agregado/evidence_access.md`

Gerado a partir do run real da AWS `high-contention-20261109-224151-s4202-r1-6125`, processo `sync-1`, pedido `c1-0001`:

- Espera local: **10,935 ms** (`ENTER.mono_ns − REQUEST.mono_ns`)
- Duração da seção crítica (observador): **259,464 ms** (`END − BEGIN`)
- Quando entrou, a fila tinha **5** pedidos pendentes e a cabeça era `c1-0001`
- `BEGIN` no observador veio depois de `ENTER`; `RELEASE` só foi publicado após o ACK de `END`

Script gerador: `tp2/scripts/select_evidence.py`

---

## 7. Como reproduzir a avaliação

### 7.1 Pré-requisitos (host)

```bash
cd "/home/gruner-sanchez/INFORMATICA BR/SIS_DISTRIBUIDOS"
source tp2/.venv/bin/activate   # ou .venv/bin/activate para TP1
ssh-add "/home/gruner-sanchez/Descargas/SSH/kafka-cluster-key.pem"
```

### 7.2 Testes rápidos (sem Kafka AWS)

```bash
cd tp2
.venv/bin/python -m pytest -q          # 45 passed
.venv/bin/python -m compileall -q src tests
bash -n scripts/run_remote_tp2.sh
```

### 7.3 Execução local (Kafka dev)

```bash
docker compose -f docker/docker-compose.dev.yml up -d

OUT="output/prueba-$(date +%Y%m%d-%H%M%S)"
for s in control-no-sync normal high-contention uneven-load scale-10; do
  .venv/bin/python src/harness/run_experiment.py \
    --scenario "src/harness/scenarios/$s.yaml" \
    --out "$OUT"
done
.venv/bin/python src/harness/aggregate.py --root "$OUT" --out "$OUT/agregado"
```

### 7.4 Execução completa na AWS

```bash
# Preflight
tp2/scripts/run_remote_tp2.sh 13.59.155.120 all --preflight

# Todos os 5 cenários obrigatórios
tp2/scripts/run_remote_tp2.sh 13.59.155.120 all

# Resultado esperado: 14/14 PASS (V1–V8)
```

### 7.5 Extensões semáforo (AWS)

```bash
tp2/scripts/run_remote_tp2.sh 13.59.155.120 extension-semaphore
tp2/scripts/run_remote_tp2.sh 13.59.155.120 extension-semaphore-k3
```

### 7.6 Grafana

```bash
tp1/scripts/tunnels.sh 13.59.155.120
# Acesse http://localhost:3000 (admin/admin)
# Dashboard: Kafka TP2 - envio e recepcao
```

Para manter o tópico visível após a corrida:

```bash
TP2_KEEP_TOPIC=1 tp2/scripts/run_remote_tp2.sh 13.59.155.120 normal
```

---

## 8. Limitações e decisões abertas

| Limitação | Detalhe |
|---|---|
| Não tolera queda de 2 brokers | Quórum KRaft (3 voters) precisa de maioria (2). A queda de 1 broker foi validada em §5.4 |
| Não tolera queda da `monitor` | Todos os processos TP2 rodam nela; sem redundância de aplicação |
| Não tolera falha de nó dentro da CS | Se o nó na cabeça cair sem publicar `RELEASE`, a fila trava |
| `kafka_consumergroup_lag` vazio | `enable.auto.commit=false` por decisão de design |
| Slides 10–15 | Fase posterior, não parte desta spec |

---

## 9. Checklist de entrega (seção 13 da SPEC)

| Ítem | Status |
|---|---|
| Código fonte, scripts de carga, verificador de propriedades | ✅ |
| README.md pt-BR: instalação, execução, dependências e versões | ✅ |
| Logs selecionados (evidência de acesso concreto) | ✅ (`evidence_access.md`) |
| Execução com sync desativada (overlap detectado) e ativada | ✅ (`control-no-sync` + cenários sync) |
| ≥3 repetições de carga normal e alta contenção; semillas registradas | ✅ (3 repetições, seeds em `meta.json`) |
| Comparação custo teórico (2N+2) vs observado | ✅ (coincidência exata: 12 para N=5, 22 para N=10) |
| Declaração explícita de hipóteses e broker como sequenciador | ✅ (README §1.1, §1.2) |
| Sem credenciais no repositório | ✅ (`.gitignore`, claves fora do repo) |
| Slides 10–15 | ⏳ Fase posterior |

---

## 10. Conclusão

O TP2 implementa exclusão mútua B6 sobre Kafka usando uma única partição como log totalmente ordenado, com o broker atuando como sequenciador. Todas as 14 execuções obrigatórias na AWS passaram nas verificações V1–V8, confirmando:

1. **Exclusão mútuativa:** `overlaps = 0` em todos os cenários sincronizados.
2. **Completude:** todo pedido publicado tem exatamente um `COMMITTED`.
3. **Ordem total:** todos os processos leem a mesma sequência de offsets.
4. **Custo ótimo:** mensagens por entrada coincidem com o teórico `2N + 2`.
5. **Escalabilidade:** o cenário `scale-10` (10 nós) manteve `max_active=1` e `overlaps=0`.

O sistema está pronto para entrega, faltando apenas os slides (fase posterior).

---

**Arquivos principais:**

- `tp2/README.md` — guia pt-BR, execução, resultados, runbook Grafana
- `tp2/AWS.md` — preparação, execução, troubleshooting na AWS
- `tp2/DECISIONES.md` — decisões D1–D9
- `tp2/output/agregado/report.md` — relatório agregado dos runs
- `tp2/output/agregado/evidence_access.md` — evidência de acesso concreto
- `tp1/monitor/grafana/dashboard-tp2.json` — dashboard de envio/recepção
- `tp2/PLAN_TP2_EJECUCION.md` — plano por fases (fase 7 concluída)
