# Comparativo: 100-uniform

| | round-robin | by-type-status | kafka-default | kafka-default-small-batch |
|---|---|---|---|---|
| Partições usadas | 100/100 | 29/100 | 100/100 | 100/100 |
| Fator máx/média | 1,00 | 6,79 | 2,10 | 1,18 |
| Eventos por thread (mín–máx) | 600–600 | 0–4.073 | 148–1.262 | 490–705 |
| Maior fila numa partição | 1 | 2.972 | 444 | 65 |
| Latência P50 | 507 ms | 210,9 s | 30,0 s | 2,3 s |
| Latência P95 | 509 ms | 419,8 s | 97,8 s | 6,6 s |
| Latência P99 | 509 ms | 1.228,8 s | 128,0 s | 9,7 s |
| Latência máxima | 678 ms | 1.438,5 s | 179,8 s | 22,4 s |
| Tempo para zerar o lag depois da produção | 1 s | 1.439 s | 133 s | 9 s |

Latência: do timestamp do registro no Kafka ao fim do processamento, em todas as mensagens desde o start do braço. Maior fila: o maior lag que uma única partição teve na rodada.

![Lag total por braço ao longo da rodada](comparativo.gif)
