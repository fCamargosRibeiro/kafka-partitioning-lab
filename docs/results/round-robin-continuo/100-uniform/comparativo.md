# Comparativo: 100-uniform

| | round-robin | by-type-status | kafka-default |
|---|---|---|---|
| Partições usadas | 100/100 | 29/100 | 100/100 |
| Fator máx/média | 1,00 | 6,79 | 2,00 |
| Eventos por thread (mín–máx) | 600–600 | 0–4.073 | 148–1.198 |
| Maior fila numa partição | 1 | 2.975 | 668 |
| Latência P50 | 515 ms | 220,2 s | 29,4 s |
| Latência P95 | 527 ms | 436,2 s | 101,9 s |
| Latência P99 | 531 ms | 1.253,4 s | 181,2 s |
| Latência máxima | 663 ms | 1.474,8 s | 293,8 s |
| Tempo para zerar o lag depois da produção | 1 s | 1.476 s | 131 s |

Latência: do timestamp do registro no Kafka ao fim do processamento, em todas as mensagens desde o start do braço. Maior fila: o maior lag que uma única partição teve na rodada.

![Lag total por braço ao longo da rodada](comparativo.gif)
