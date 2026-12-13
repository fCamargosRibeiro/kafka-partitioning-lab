# Comparativo: 100-uniform

| | round-robin | by-type-status | kafka-default | kafka-default-small-batch |
|---|---|---|---|---|
| Partições usadas | 100/100 | 29/100 | 9/100 | 97/100 |
| Fator máx/média | 1,00 | 6,33 | 12,67 | 2,83 |
| Eventos por thread (mín–máx) | 6–6 | 0–38 | 0–76 | 4–17 |
| Maior fila numa partição | 1 | 9 | 41 | 4 |
| Latência P50 | 503 ms | 1,5 s | 17,3 s | 980 ms |
| Latência P95 | 541 ms | 4,9 s | 52,0 s | 2,1 s |
| Latência P99 | 612 ms | 6,0 s | 58,1 s | 2,6 s |
| Latência máxima | 655 ms | 6,3 s | 60,3 s | 2,8 s |
| Tempo para zerar o lag depois da produção | 2 s | 4 s | 35 s | 3 s |

Latência: do timestamp do registro no Kafka ao fim do processamento, em todas as mensagens desde o start do braço. Maior fila: o maior lag que uma única partição teve na rodada.

![Lag total por braço ao longo da rodada](comparativo.gif)
