# TP3 — Cluster Store MongoDB replicado + Cluster Sync

**BCC362 — Sistemas Distribuídos**

Trilha B1 — MongoDB replica set · Família F2 (Store) · dezembro/2026

Integrantes: _(preencher)_

---

## 1. O que mudou do TP2 para o TP3

| TP2 | TP3 |
|---|---|
| Sync Kafka (B6) com 5 nós | Mantido: mesmos 5 nós e protocolo |
| Seção crítica simulada com `sleep` | **Store real** MongoDB replicado |
| Sem estado durável do recurso | Documento `R` com contador e histórico |
| Falhas F1/F3 no Cluster Sync | **Família F2** no Cluster Store |

**Pergunta central:** quando o Store falha, o que o cliente pode afirmar que
foi confirmado, e o que acontece com pedidos em voo, repetidos ou confirmados
antes da falha?

---

## 2. Arquitetura

```
 c1..c5  ──TCP──►  sync-1..sync-5  ──ACQUIRE/RELEASE──►  Kafka (B6)
                        │
                        │ findOneAndUpdate (w:majority, j:true)
                        ▼
              ┌─────────────────────────┐
              │  MongoDB replica set rs0 │
              │  27017    27018   27019  │
              │  PRIMARY  SECOND. SECOND.│
              └─────────────────────────┘
```

- 5 clientes, 10–50 pedidos cada, `request_id = (client_id, sequencia)`.
- 5 processos Sync; a exclusão mútua continua no log Kafka (B6).
- 3 mongod **com dados** (sem arbiter), N=3, maioria 2.
- Execução: Docker local reproduzível + **4 VMs EC2** (3 VMs com Kafka do TP1
  e `mongod`; VM `monitor` com harness, falhas via SSH/systemd).

---

## 3. Contrato, R e deduplicação atômica

```python
WriteConcern(w="majority", j=True, wtimeout=5000)
ReadConcern("majority") · ReadPreference.PRIMARY · retryWrites=False
```

```python
find_one_and_update(
  {"_id": "R", "history.request_id": {"$ne": rid}},
  {"$inc": {"counter": 1, "version": 1},
   "$push": {"history": entry}},
  return_document=AFTER)
```

- `w:majority` = **2 de 3** membros; `j:true` = journal no primário.
- Filtro + incremento são **uma única operação atômica** no primário.
- Rid repetido não casa o filtro → `lookup` majority → `DUPLICATE`.
- Invariante verificada: `counter == version == len(history)`.
- Timeout/erro não prova rejeição: o nó consulta `R` por rid antes de responder.

---

## 4. Integração com o Cluster Sync (B6)

1. Cliente envia `REQUEST(rid)` ao nó.
2. Nó publica `ACQUIRE(rid)` no log Kafka de 1 partição.
3. Quando o pedido é a cabeça da fila, entra na seção crítica.
4. Executa `findOneAndUpdate` no Store.
5. Publica `RELEASE(rid)` (em `finally`) e responde `COMMITTED`.
6. Se a resposta não chega, o cliente reenvia o **mesmo rid**; o cache
   idempotente do nó e o filtro do Store evitam duplo efeito.

`COMMITTED` só é emitido depois do ACK do Store com o contrato completo.

---

## 5. Família F2 e matriz E0–E9

| Momento | Cenários | Pergunta |
|---|---|---|
| **F2.1 — repouso** | E2, E3 | há eleição? o cliente percebe? |
| **F2.2 — em voo** | E4 | o resultado é desconhecido? há duplo efeito? |
| **F2.3 — propagação** | E5, E6 | a maioria 2/3 continua? |

| # | Falha | WC | O que mede |
|---|---|---|---|
| E0 | nenhuma | majority | baseline correto |
| E1 | nenhuma | 1 | baseline de latência |
| E2 | mata secundário | majority | maioria preservada |
| E3 | mata primário | majority | eleição/reconexão |
| E4 | escrita bloqueada + kill | majority | desconhecido + retry do cliente |
| E5 | pausa secundário | majority | propagação/maioria |
| E6 | pausa + kill primário | majority | mid-write |
| E7 | perde quórum | majority | nenhum COMMITTED novo; UNKNOWN→DUPLICATE |
| E8 | mata primário | 1 | comparação com E3 |
| E9 | 2 secundários parados + kill | 1 | rollback observável |

Cada cenário: **3 repetições**, 5 clientes, 50 pedidos, `capacity=1`.

---

## 6. E9: a janela adversária do `w:1`

```
1. para mongo2 e mongo3          → sem maioria; primário aceita w:1
2. clientes confirmam escritas   → só existem no primário
3. mata o primário               → não replica
4. sobe mongo2/mongo3            → elegem novo primário sem essas escritas
5. sobe o primário antigo        → rollback das escritas w:1
```

Resultado exigido pelo verificador: `CONFIRMED_BUT_MISSING > 0` — o cliente
recebeu `COMMITTED`, mas o efeito sumiu do histórico final de `R`.

Na matriz: **28, 30 e 26** confirmados perdidos nas três repetições.

---

## 7. Retry, `UNKNOWN` e deduplicação: evidência

- **E4 (cliente → nó):** timeout de 2 s durante escrita bloqueada; o cliente
  reenvia o mesmo rid → **5 reenvios/run**, `CACHE_HIT:inflight/completed`,
  nenhum segundo `STORE_ATTEMPT`, 0 duplicados.
- **E7 (nó → Store):** em cada run, um pedido recebe `UNKNOWN` após esgotar o
  deadline; o cliente reenvia o mesmo rid; o Store encontra o efeito com
  `readConcern:"majority"` e responde `DUPLICATE` via `lookup_duplicate`.
- **Probe integrado (`store_fault_probe.py`):**
  - mesmo rid 2× → `APPLIED`, `DUPLICATE`; `counter=1`;
  - 8 threads, mesmo rid → 1 `APPLIED`, 7 `DUPLICATE`; `counter=1`;
  - failpoint persistente → `UNKNOWN` sem efeito; retry → `APPLIED` uma vez.

---

## 8. Verificação V1–V9

| Check | Verifica |
|---|---|
| V1 | exclusão mútua (`max_active ≤ capacity`) |
| V2 | completude: `COMMITTED` ou `GAVE_UP`; sem duplicata |
| V3 | `counter == version == len(history)`; sem efeito duplicado |
| V4 | contrato: WC/journal/RC e `store_status` corretos |
| V5 | convergência dos 3 membros e mesmos `request_id` |
| V6 | em perda de quórum, nenhum `COMMITTED` na janela |
| V7 | troca de primário e termo não decrescente |
| V8 | ações de injeção registradas |
| V9 | `majority` sem perda; `w:1` pode perder (E9 exige) |

Classificação por rid: aplicado uma vez (confirmado/não confirmado), não
aplicado, confirmado-mas-ausente, duplicado, desconhecido.

---

## 9. Monitoramento em três camadas

1. **Por run:** JSONL, snapshots dos 3 membros, `verification.json`,
   `summary.json` e evidência compacta versionada em `tp3/evidencias/`
   (Docker) e `tp3/evidencias/aws-vm/` (4 VMs AWS).
2. **Prometheus + Grafana:** 3 `mongodb_exporter` + exporter da aplicação
   (`tp3_store_*`: contador/histórico de R, estado, lag, termo, trocas de
   primário); dashboard provisionado UID `tp3-store`. Na AWS, a VM `monitor`
   reutiliza Prometheus/Grafana/`kafka_exporter` do TP1.
3. **Agregação:** `aggregate.py` → `aggregate.csv` + `report.md`.

Fotografia das consultas locais: `tp3/evidencias/monitoring.md` (4 targets `up`).

---

## 10. Resultados — baseline e F2.1

<!-- RESULTADOS_F21:START -->
| Cenário | WC | Confirmados | Disponibilidade | Indisp. (s) | Recup. (s) | p95 (s) | Perdidos |
|---|---|---:|---:|---:|---:|---:|---:|
| E2 | majority | 50/50 | 1.000 | 0.07 | 17.76 | 0.077 | 0 |
| E3 | majority | 50/50 | 1.000 | 4.82 | 23.67 | 4.670 | 0 |
<!-- RESULTADOS_F21:END -->

Leitura: falha de secundário não elege; falha de primário elege e o cliente
espera, mas não perde pedidos com `majority`.

---

## 11. Resultados — F2.2/F2.3 e quórum

<!-- RESULTADOS_F23:START -->
| Cenário | WC | Confirmados | Disponibilidade | Indisp. (s) | Recup. (s) | p95 (s) | Perdidos |
|---|---|---:|---:|---:|---:|---:|---:|
| E4 | majority | 50/50 | 1.000 | 4.46 | 19.41 | 5.368 | 0 |
| E5 | majority | 50/50 | 1.000 | 0.18 | 14.27 | 0.107 | 0 |
| E6 | majority | 50/50 | 1.000 | 0.67 | 13.91 | 9.374 | 0 |
| E7 | majority | 50/50 | 1.000 | 31.01 | 43.34 | 30.769 | 0 |
<!-- RESULTADOS_F23:END -->

Leitura: a maioria 2/3 continua na pausa de um secundário; sem maioria (E7) não
há `COMMITTED` novo na janela e o pedido afetado vira `UNKNOWN` → retry já
deduplicado no Store.

---

## 12. Resultados — `w:1` e rollback

<!-- RESULTADOS_W1:START -->
| Cenário | WC | Confirmados | Disponibilidade | Indisp. (s) | Recup. (s) | p95 (s) | Perdidos |
|---|---|---:|---:|---:|---:|---:|---:|
| E0 | majority | 50/50 | 1.000 | — | — | 0.115 | 0 |
| E1 | 1 | 50/50 | 1.000 | — | — | 0.080 | 0 |
| E8 | 1 | 50/50 | 1.000 | 5.44 | 21.94 | 5.404 | 0 |
| E9 | 1 | 50/50 | 1.000 | 7.97 | 22.77 | 0.217 | 84 |
<!-- RESULTADOS_W1:END -->

Leitura: `w:1` é mais barato em latência, mas não sobrevive à janela sem
replicação. E9 transforma a possibilidade em perda observada (84 no total).

---

## 13. Limitações, conclusões e demonstração

- **30/30 runs PASS**, 0 duplicados, 0 perdas com `majority`; E9 com 84 perdas
  confirmadas sob `w:1`.
- N=3 com dados, sem arbiter; Kafka local de 1 nó no Docker, e 3 brokers do TP1
  (tópico RF=1 por cenário) nas VMs AWS.
- `enableTestCommands=1` e timeout forçado de 2 s em E4 são de laboratório.
- **Executado em 4 VMs EC2** reutilizadas do TP1 (`kafka-1..3` com Kafka +
  `mongod`; `monitor` com harness), falhas reais via SSH/systemd; Terraform +
  Ansible em `tp3/infra/`, sem credenciais no repositório.
- **Demo:** `tp3/scripts/run_matrix.sh`, `tp3/scripts/store_fault_probe.py`,
  `tp3/evidencias/aws-vm/`, `tp3/evidencias/` e dashboard Grafana `tp3-store`.

**Perguntas?** Obrigado.

- Repositório: `tp3/` · Relatório: `RELATORIO_TP3.md`
