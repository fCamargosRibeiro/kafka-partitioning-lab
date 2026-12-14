# O rebalance não leva o lag em conta

Rodada: protocolo clássico (`CooperativeStickyAssignor`), 10 threads, distribuição uniforme. A segunda instância (8081) foi ligada em t+26 s.
Dados: `results/classic/10-uniform-rebalance/` e `logs/classic/10-uniform-rebalance/` (este último só local).

## A instância antiga para de processar

Mensagens processadas no cenário `balanced`, por instância, consultadas no Prometheus (`experiment_events_processed_total`), com t0 = 00:37:22:

| Instante | 8080 | 8081 |
|---|---|---|
| t+10 s | 17.330 | |
| t+20 s | 36.430 | |
| t+26 s | 47.920 | 0 |
| t+30 s | **54.000** | 0 |
| t+34 s | **54.000** | 5.060 |
| t+40 s | **54.000** | 16.545 |
| t+50 s | **54.000** | 35.709 |
| t+56 s | **54.000** | 46.000 |

A partir do rebalance, a 8080 não processa mais nada, e a 8081 faz sozinha as 46.000 mensagens restantes. O drain levou 55,2 s, contra 53,7 s sem a segunda instância.

## O que o assignor fez

Log da consumer 1 da 8080 (`consumer-order-service.balanced-1`):

```text
00:37:22.543 Adding newly assigned partitions: [balanced-0, balanced-10, balanced-20, ..., balanced-90]
00:37:50.906 Revoke previously assigned partitions [balanced-50, balanced-60, balanced-70, balanced-80, balanced-90]
00:37:50.906 Notifying assignor about the new Assignment(partitions=[balanced-0, balanced-10, balanced-20, balanced-30, balanced-40])
```

O assignor sticky fez o que promete: manteve metade das partições com o dono atual e moveu só a outra metade.

## Por que isso não ajudou

Lag de cada partição dessa consumer às 00:37:51, logo depois do rebalance (`experiment_partition_lag`):

| Partição | Lag | Ficou com |
|---|---|---|
| 0, 10, 20, 30, 40 | **0** | 8080 |
| 50 | 845 | 8081 |
| 60 | 1.009 | 8081 |
| 70 | 989 | 8081 |
| 80 | 1.002 | 8081 |
| 90 | 1.015 | 8081 |

A consumer drena as partições mais ou menos uma de cada vez. Quando o rebalance chegou, as partições que ela manteve já estavam vazias, e todo o backlog foi para a instância nova. A capacidade total de processamento não mudou. O mesmo padrão (8080 parada em exatamente 54.000) apareceu na primeira bateria.
