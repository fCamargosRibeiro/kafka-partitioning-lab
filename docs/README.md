# Experimento de particionamento: dados e evidências

Material de apoio do experimento descrito no [README do projeto](../README.md): resultados brutos de cada rodada, uma tabela consolidada e os trechos de log que sustentam as conclusões. O script que reproduz as rodadas está em [`scripts/run-scenario.sh`](../scripts/run-scenario.sh).

As baterias `classic`, `kip848-*` e `v1-ghost-consumers` foram medidas quando o experimento ainda vivia no projeto [order-service](https://github.com/fCamargosRibeiro/order-service). Por isso os logs e as evidências citam os groups `order-service.balanced` e `order-service.by-type-status`; neste projeto eles se chamam `partitioning-lab.*`. A bateria `lab-validation-classic` foi medida aqui e confirma os mesmos números.

## Conteúdo

```text
docs/
├── README.md                 # este arquivo
├── results-summary.csv       # todas as rodadas, uma linha por cenário
├── results/
│   ├── classic/              # protocolo clássico, CooperativeStickyAssignor
│   ├── kip848-heartbeat-5s/  # KIP-848, heartbeat padrão do broker
│   ├── kip848-heartbeat-1s/  # KIP-848, heartbeat de 1 s
│   ├── lab-validation-classic/  # protocolo clássico, medido neste projeto (validação da extração)
│   ├── drain-quatro-bracos-classic/          # drain com os quatro cenários, protocolo clássico
│   ├── drain-quatro-bracos-kip848-heartbeat-1s/  # drain com os quatro cenários, KIP-848, heartbeat de 1 s
│   ├── drain-quatro-bracos-kip848-heartbeat-5s/  # drain com os quatro cenários, KIP-848, heartbeat padrão do broker
│   ├── continuo-quatro-bracos/ # produção contínua com os quatro cenários (round-robin, by-type-status, kafka-default, kafka-default-small-batch)
│   ├── round-robin-continuo/ # produção contínua com os três primeiros cenários, antes do kafka-default-small-batch
│   └── v1-ghost-consumers/   # primeira bateria, contaminada; guardada como registro do erro
├── evidence/
│   ├── 01-rebalance-ignora-lag.md
│   ├── 02-kip848-heartbeat.md
│   └── 03-consumers-fantasmas.md
└── logs/                     # logs completos das rodadas (~26 MB); fora do git, só na máquina local
```

As baterias `continuo-quatro-bracos` e `round-robin-continuo` usam a produção contínua e têm outros arquivos (`lag.csv`, `tailSeconds.txt`, `comparativo.md` e `comparativo.gif`), descritos no [README do projeto](../README.md#como-rodar). As baterias `drain-quatro-bracos-*` são o drain com pré-carga refeito com os quatro cenários atuais, com o modo drain do script. Nenhuma delas entra no `results-summary.csv`.

Nas baterias de drain com pré-carga, cada cenário em `results/<bateria>/<threads>-<distribuição>[-rebalance]/` tem três arquivos:
- `producer.txt`: membros no group antes da rodada (só nas baterias refeitas) e ocupação de partições de cada tópico.
- `status.json`: resposta do `GET /experiment/status` ao fim da rodada.
- `threads.txt`: mensagens processadas por thread de consumer, no formato `instância thread total`.

## `results-summary.csv`

Uma linha por cenário e por rodada (58 linhas). Números com ponto decimal, separador vírgula.

| Coluna | Significado |
|---|---|
| `battery` | `classic`, `kip848-heartbeat-5s`, `kip848-heartbeat-1s`, `lab-validation-classic` ou `v1-ghost-consumers/...` (contaminada) |
| `group_protocol` | `classic` ou `consumer` (KIP-848) |
| `threads_per_instance` | `CONCURRENCY` de cada listener |
| `distribution` | `uniform` ou `skewed` (60% OPEN, 20% PROCESSING, 5% para cada outro status) |
| `rebalance` | `true` quando uma 2ª instância entrou no meio do drain |
| `arm` | `balanced` (chave = id da ordem) ou `by-type-status` (chave = tipo:status) |
| `drain_s` | do start até o lag do group zerar |
| `settle_s` | do start até a última mudança de atribuição de partições na instância 8080 (vazio na primeira bateria clássica) |
| `events` | mensagens no tópico |
| `empty_partitions` | partições sem nenhuma mensagem |
| `max_thread_msgs` | mensagens da thread mais carregada; define o piso do drain (× 5 ms) |
| `idle_threads` | threads que não processaram nenhuma mensagem |
| `msgs_8080`, `msgs_8081` | mensagens processadas por instância |

Todas as rodadas usaram 100 mil eventos, 5 ms de custo por mensagem, 100 partições por tópico, `max.poll.records=100` e os dois cenários na mesma JVM, numa única máquina, com uma rodada por configuração. Entre rodadas idênticas, o drain variou até ~10%.

## Linha do tempo

A ordem em que as coisas aconteceram, útil como roteiro de artigo ou vídeo:

1. **Hipótese:** com 100 partições, produzir com chave tipo+status deixa os eventos menos balanceados que um "round robin", e o consumer fica mais lento com a mesma configuração.
2. **Desenho:** dois tópicos idênticos, os mesmos eventos publicados nos dois e só a chave mudando. O "round robin" virou chave = id da ordem, porque o partitioner sticky (chave nula) e o `RoundRobinPartitioner` têm distorções próprias.
3. **Antes de rodar:** 5 tipos × 6 status = 30 chaves. O cálculo com murmur2 (`PartitionOccupancyTest`) mostrou 29 partições ocupadas de 100, com duas chaves colidindo.
4. **Primeira rodada (10 threads):** 55,6 s contra 99,7 s. A carga por thread no cenário tipo+status foi de 800 a 16.829 mensagens.
5. **Bateria completa:** apareceram 23 a 28 s de "formação do group" com 50 threads e a conclusão de que muitos consumers custam caro.
6. **Rebalance:** a segunda instância não acelerou o cenário balanceado. O assignor manteve as partições já drenadas na instância antiga ([evidência](evidence/01-rebalance-ignora-lag.md)).
7. **KIP-848:** mais lento. A atribuição avança a cada heartbeat de 5 s ([evidência](evidence/02-kip848-heartbeat.md)).
8. **O erro:** épocas altas no log do KIP-848 revelaram consumers fantasmas de rodadas encerradas com kill forçado. A "formação de 23 a 28 s" era espera pelo session timeout ([evidência](evidence/03-consumers-fantasmas.md)).
9. **Correção e repetição:** encerramento gracioso, groups conferidos vazios antes de cada rodada, todas as baterias refeitas. O cenário balanceado com 50 threads caiu para 12,3 s.
10. **Heartbeat de 1 s:** o KIP-848 estabiliza em ~4–7 s e o drain do cenário balanceado com 50 threads cai de 27,1 s para 16,0 s, ainda acima do clássico.
11. **Extração para este projeto:** o experimento saiu do order-service para o kafka-partitioning-lab. A bateria clássica repetida aqui reproduziu os números (`lab-validation-classic`).

## Reproduzir

```bash
docker compose up -d
RATE=100 DURATION=10m scripts/run-scenario.sh 100 uniform   # grava em results/continuo-quatro-bracos/100-uniform
MODE=drain scripts/run-scenario.sh 50 uniform                 # grava em results/drain-quatro-bracos-classic/50-uniform
MODE=drain scripts/run-scenario.sh 10 uniform 20              # rebalance: 2ª instância em t+20 s
GROUP_PROTOCOL=consumer BATTERY=drain-quatro-bracos-kip848-heartbeat-1s MODE=drain scripts/run-scenario.sh 50 uniform
```

No contínuo, a pasta padrão é `continuo-quatro-bracos` (com o sufixo do protocolo fora do clássico); no drain, `drain-quatro-bracos-<protocolo>`. `BATTERY` troca o nome. Para o KIP-848 com heartbeat de 5 s, recrie o broker com `KIP848_HEARTBEAT_MS=5000 docker compose up -d kafka` e use `BATTERY=drain-quatro-bracos-kip848-heartbeat-5s`. Uma rodada que repete o nome de uma bateria existente sobrescreve o cenário correspondente. As baterias de drain antigas (`classic`, `kip848-*`, `lab-validation-classic`) usavam o cenário `balanced` e os comandos `--events` e `group=both`, que não existem mais; elas ficam como registro.
