# KIP-848: a atribuição avança no ritmo do heartbeat

Rodadas: protocolo do KIP-848 (`group.protocol=consumer`), 50 threads, distribuição uniforme, heartbeat do broker em 5 s (padrão do Kafka) e em 1 s.
Dados: `results/kip848-heartbeat-5s/50-uniform/` e `results/kip848-heartbeat-1s/50-uniform/`.

## Configuração do broker

```text
# padrão do Kafka 4.1
group.consumer.heartbeat.interval.ms=5000
group.consumer.min.heartbeat.interval.ms=5000
group.consumer.assignors=uniform,range

# compose.yaml do projeto (KIP848_HEARTBEAT_MS, padrão 1000)
group.consumer.heartbeat.interval.ms=1000
group.consumer.min.heartbeat.interval.ms=1000
```

## A primeira consumer recebe tudo, e as outras esperam o heartbeat

Group `order-service.balanced`, 50 consumers. Partições novas recebidas, por segundo (log `Adding newly assigned partitions`):

| Heartbeat 5 s (t0 00:44:31.9) | Heartbeat 1 s (t0 00:59:36.0) |
|---|---|
| 00:44:32: 1 consumer recebe **as 100 partições** | 00:59:36: 1 consumer recebe **as 100 partições** |
| 00:44:42: as outras 49 recebem as suas (**+10 s**) | 00:59:38: as outras 49 recebem as suas (**+2 s**) |
| | 00:59:40: ajustes finais |

Para passar uma partição a outra consumer, o broker primeiro revoga no dono atual e só depois atribui ao novo, e cada etapa espera um ciclo de heartbeat. Com 5 s, isso dá ~10 s.

## Efeito no drain (50 threads, uniforme)

| | Clássico | KIP-848, heartbeat 5 s | KIP-848, heartbeat 1 s |
|---|---|---|---|
| Estabilização do group | 0,8 s | 11,4 s | 5,2 s |
| Drain `balanced` | 12,3 s | 27,1 s | 16,0 s |
