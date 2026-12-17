# Relatório agregado — TP3

Gerado automaticamente por `tp3/src/harness/aggregate.py`.

## Visão por cenário

| Cenário | Runs | PASS | Pedidos | Confirmados | Disponibilidade | Indisponibilidade (s) | Latência mediana (s) | p95 (s) | Store mediana (s) | Duplicados | Confirmados perdidos |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| E0-baseline-majority | 3 | 3 | 150 | 150 | 1.000 | — | 0.077 | 0.115 | 0.015 | 0 | 0 |
| E1-baseline-w1 | 3 | 3 | 150 | 150 | 1.000 | — | 0.042 | 0.080 | 0.008 | 0 | 0 |
| E2-f2-1-secondary-idle | 3 | 3 | 150 | 150 | 1.000 | 0.074 | 0.018 | 0.077 | 0.009 | 0 | 0 |
| E3-f2-1-primary-idle | 3 | 3 | 150 | 150 | 1.000 | 4.820 | 0.013 | 4.670 | 0.008 | 0 | 0 |
| E4-f2-2-primary-inflight | 3 | 3 | 150 | 150 | 1.000 | 4.465 | 0.024 | 5.368 | 0.011 | 0 | 0 |
| E5-f2-3a-secondary-propagation | 3 | 3 | 150 | 150 | 1.000 | 0.176 | 0.016 | 0.107 | 0.008 | 0 | 0 |
| E6-f2-3b-primary-midwrite | 3 | 3 | 150 | 150 | 1.000 | 0.669 | 0.021 | 9.374 | 0.011 | 0 | 0 |
| E7-quorum-loss | 3 | 3 | 150 | 150 | 1.000 | 31.014 | 0.026 | 30.769 | 0.013 | 0 | 0 |
| E8-w1-primary-failure | 3 | 3 | 150 | 150 | 1.000 | 5.439 | 0.011 | 5.404 | 0.006 | 0 | 0 |
| E9-w1-forced-rollback | 3 | 3 | 150 | 150 | 1.000 | 7.968 | 0.012 | 0.217 | 0.006 | 0 | 84 |

## Runs

| Cenário | Rep | OK | Falha | WC | Confirmados | Latência mediana | p95 | Indisponibilidade | Recuperação | Duplicados | Perdidos |
|---|---:|---|---|---|---:|---:|---:|---:|---:|---:|---:|
| E0-baseline-majority | 1 | PASS | none | majority | 50/50 | 0.154 | 0.253 | — | — | 0 | 0 |
| E0-baseline-majority | 2 | PASS | none | majority | 50/50 | 0.073 | 0.113 | — | — | 0 | 0 |
| E0-baseline-majority | 3 | PASS | none | majority | 50/50 | 0.077 | 0.115 | — | — | 0 | 0 |
| E1-baseline-w1 | 1 | PASS | none | 1 | 50/50 | 0.042 | 0.080 | — | — | 0 | 0 |
| E1-baseline-w1 | 2 | PASS | none | 1 | 50/50 | 0.026 | 0.051 | — | — | 0 | 0 |
| E1-baseline-w1 | 3 | PASS | none | 1 | 50/50 | 0.196 | 0.280 | — | — | 0 | 0 |
| E2-f2-1-secondary-idle | 1 | PASS | kill_secondary | majority | 50/50 | 0.018 | 0.077 | 0.074 | 17.011 | 0 | 0 |
| E2-f2-1-secondary-idle | 2 | PASS | kill_secondary | majority | 50/50 | 0.019 | 0.074 | 0.004 | 17.757 | 0 | 0 |
| E2-f2-1-secondary-idle | 3 | PASS | kill_secondary | majority | 50/50 | 0.018 | 0.079 | 0.159 | 17.782 | 0 | 0 |
| E3-f2-1-primary-idle | 1 | PASS | kill_primary | majority | 50/50 | 0.013 | 4.597 | 4.496 | 22.605 | 0 | 0 |
| E3-f2-1-primary-idle | 2 | PASS | kill_primary | majority | 50/50 | 0.016 | 4.906 | 4.962 | 23.697 | 0 | 0 |
| E3-f2-1-primary-idle | 3 | PASS | kill_primary | majority | 50/50 | 0.010 | 4.670 | 4.820 | 23.671 | 0 | 0 |
| E4-f2-2-primary-inflight | 1 | PASS | kill_primary_inflight | majority | 50/50 | 0.063 | 5.734 | 4.366 | 22.005 | 0 | 0 |
| E4-f2-2-primary-inflight | 2 | PASS | kill_primary_inflight | majority | 50/50 | 0.024 | 5.368 | 4.744 | 19.414 | 0 | 0 |
| E4-f2-2-primary-inflight | 3 | PASS | kill_primary_inflight | majority | 50/50 | 0.018 | 4.962 | 4.465 | 18.738 | 0 | 0 |
| E5-f2-3a-secondary-propagation | 1 | PASS | pause_secondary | majority | 50/50 | 0.019 | 0.107 | 0.035 | 14.271 | 0 | 0 |
| E5-f2-3a-secondary-propagation | 2 | PASS | pause_secondary | majority | 50/50 | 0.016 | 0.045 | 0.176 | 14.940 | 0 | 0 |
| E5-f2-3a-secondary-propagation | 3 | PASS | pause_secondary | majority | 50/50 | 0.013 | 0.147 | 0.511 | 13.759 | 0 | 0 |
| E6-f2-3b-primary-midwrite | 1 | PASS | pause_primary_kill | majority | 50/50 | 0.021 | 9.374 | 0.669 | 13.906 | 0 | 0 |
| E6-f2-3b-primary-midwrite | 2 | PASS | pause_primary_kill | majority | 50/50 | 0.031 | 9.054 | 0.779 | 15.998 | 0 | 0 |
| E6-f2-3b-primary-midwrite | 3 | PASS | pause_primary_kill | majority | 50/50 | 0.014 | 9.516 | 0.437 | 13.847 | 0 | 0 |
| E7-quorum-loss | 1 | PASS | quorum_loss | majority | 50/50 | 0.030 | 31.965 | 32.010 | 44.423 | 0 | 0 |
| E7-quorum-loss | 2 | PASS | quorum_loss | majority | 50/50 | 0.026 | 30.730 | 31.014 | 41.681 | 0 | 0 |
| E7-quorum-loss | 3 | PASS | quorum_loss | majority | 50/50 | 0.021 | 30.769 | 30.883 | 43.344 | 0 | 0 |
| E8-w1-primary-failure | 1 | PASS | w1_primary_failure | 1 | 50/50 | 0.011 | 5.561 | 5.360 | 20.959 | 0 | 0 |
| E8-w1-primary-failure | 2 | PASS | w1_primary_failure | 1 | 50/50 | 0.016 | 5.404 | 5.548 | 21.937 | 0 | 0 |
| E8-w1-primary-failure | 3 | PASS | w1_primary_failure | 1 | 50/50 | 0.010 | 5.206 | 5.439 | 22.480 | 0 | 0 |
| E9-w1-forced-rollback | 1 | PASS | w1_forced_rollback | 1 | 50/50 | 0.012 | 0.217 | 7.769 | 23.561 | 0 | 28 |
| E9-w1-forced-rollback | 2 | PASS | w1_forced_rollback | 1 | 50/50 | 0.013 | 0.134 | — | 20.889 | 0 | 30 |
| E9-w1-forced-rollback | 3 | PASS | w1_forced_rollback | 1 | 50/50 | 0.011 | 15.039 | 8.166 | 22.770 | 0 | 26 |

## Leitura

- `confirmados perdidos` deve ser 0 nos cenários com `w:majority`; em `w:1`
  ele é o resultado observado da janela de replicação, não uma garantia.
- `duplicados` deve ser 0 em todos os cenários: a deduplicação é feita no
  caminho de atualização de R, com filtro atômico por `request_id`.
- `recuperação` é o tempo entre a primeira falha e a convergência final dos
  três membros; em falhas de secundário não há eleição.
- Latências são medianas das medianas por run (não misturam amostras de
  runs com cargas diferentes).
