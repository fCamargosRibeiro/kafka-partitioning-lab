# Spec: particionamento round-robin x chave x padrão do Kafka, com produção contínua

Status: **aprovada** (2026-12-12)

## Objetivo

Testar a hipótese observada no Pix: com processamento lento (cerca de 500 ms por mensagem) e fluxo alto, várias mensagens seguidas caem na mesma partição, formam fila, e a última delas espera muito mais que a média. Trocar para round-robin espalha as mensagens, acaba com a fila e derruba a latência da cauda.

A POC passa a produzir **de forma contínua, a uma taxa fixa, durante um tempo fixo**, nos três tópicos ao mesmo tempo, com o consumer já ligado. Para cada mensagem, mede o tempo entre o timestamp do Kafka e o fim do processamento.

| Braço | Como o producer envia | O que mostra |
|---|---|---|
| `round-robin` | sem chave, com o `RoundRobinPartitioner` | uma mensagem por partição, em rodízio: a fila mais curta possível |
| `kafka-default` | sem chave e sem configurar particionador (sticky uniforme, KIP-794) | o que acontece quando ninguém pensa em particionamento: o sticky fica numa partição até juntar `batch.size` bytes, e as mensagens chegam em rajadas na mesma partição |
| `by-type-status` | chave `tipo:status`, particionador padrão (hash) | a concentração em no máximo 30 partições quando a chave tem baixa cardinalidade |

Para cada braço, o experimento mede:
- a latência (timestamp do Kafka até o fim do processamento) em P50, P95, P99 e máximo;
- a maior fila numa única partição ao longo da rodada;
- a distribuição por partição e por thread;
- o lag ao longo do tempo e o tempo para zerar o lag depois do fim da produção.

No fim, uma rodada gera um GIF do lag e uma tabela comparativa.

## Contexto

- **Uma thread por partição.** O efeito só aparece quando cada partição tem a sua própria thread, como no Pix, que tinha muitos pods. Com 10 threads para 100 partições, cada thread junta as filas de 10 partições e o efeito some na média. Por isso a rodada desta spec usa `CONCURRENCY=100` em cada braço.
- **Carga abaixo da capacidade.** Com 500 ms por mensagem, cada thread processa 2 mensagens/s, e um braço com 100 threads processa até 200/s. A taxa padrão de 100/s por tópico ocupa 50% da capacidade. Nessa carga, só a distribuição explica uma fila longa. O `by-type-status` usa no máximo 30 partições, ou seja, até 60/s: nele o lag cresce durante toda a rodada, e isso é parte do resultado.
- **Fonte do tempo.** A latência usa o timestamp do registro Kafka (`CreateTime`, o padrão), que o producer grava no `send()`. Producer e consumer rodam na mesma máquina e usam o mesmo relógio. O `LogAppendTime` não é usado porque usa o relógio do broker, que roda na VM do Docker e pode estar defasado do relógio do Windows.
- O braço `balanced` (chave = id da ordem) sai do experimento. Os resultados dele em `docs/results/` ficam como histórico e não são alterados.
- A ordem por chave não é requisito da POC. Os braços sem chave não garantem ordem entre os eventos de uma mesma ordem de serviço, e isso é aceito.

## Decisões

Registradas aqui para não depender da conversa:

- D1. O `balanced` sai, e a constante `Topics.BALANCED` é removida.
- D2. Os valores `--target` e `group=` passam a ser `round-robin`, `by-type-status`, `kafka-default` e `all`. O `both` deixa de existir.
- D3. A carga é contínua, por taxa e duração, e não mais um número fixo de eventos produzidos antes do start (2026-12-12; substitui a pré-carga).
- D4. A latência é medida pelo timestamp do registro Kafka, e não pelo `producedAt` do corpo.
- D5. O timer de latência publica histograma, e o status traz os percentis da rodada inteira.
- D6. O script, o dashboard e um gerador de comparativo (GIF e tabela) fazem parte da entrega.
- D7. A comparação usa uma única instância do consumer. O cenário com segunda instância (rebalance) fica fora desta spec.
- D8. A branch é `particionamento-round-robin`, criada a partir da `main`.
- D9. Os percentis do status (R17) vêm do HdrHistogram 2.2.2, com 2 dígitos significativos (erro relativo de até 1%). A biblioteca já estava no classpath de runtime do consumer, trazida pelo Micrometer, e passa a ser declarada explicitamente, na mesma versão. Escolha do usuário na T5 (2026-12-12), no lugar de um histograma próprio.

## Invariantes

- O braço `by-type-status` não muda: tópico `service-orders.by-type-status`, chave `tipo:status`, listener `by-type-status`, group `partitioning-lab.by-type-status` e tag `group=by-type-status`.
- Os tópicos `service-orders.round-robin` e `service-orders.kafka-default` têm 100 partições e a mesma configuração de `service-orders.by-type-status`.
- O `ServiceOrderEvent` não muda. O `producedAt` continua no corpo, mas deixa de ser usado na latência.
- O custo simulado, a concorrência por braço e o protocolo de group continuam configuráveis pelas variáveis atuais (`CONCURRENCY`, `PROCESSING_COST`, `GROUP_PROTOCOL`). Só os valores padrão do script mudam.
- O formato atual dos campos do `/experiment/status` não muda. Os campos novos são acrescentados.
- `docs/results/` e `docs/evidence/` existentes não são alterados.

## Regras

### Braços e contrato (`event-contract`)

- R1. O `ExperimentTopic` passa a ter três braços: `ROUND_ROBIN` (`round-robin`), `BY_TYPE_STATUS` (`by-type-status`) e `KAFKA_DEFAULT` (`kafka-default`). O `BALANCED` é removido.
- R2. Cada braço declara a sua estratégia de particionamento: chave com hash, round-robin ou padrão sem chave. Nos braços sem chave, a chave é nula. O contrato não depende do cliente Kafka.
- R3. `Topics` passa a ter `ROUND_ROBIN = "service-orders.round-robin"`, `BY_TYPE_STATUS` (sem mudança) e `KAFKA_DEFAULT = "service-orders.kafka-default"`. O `BALANCED` é removido.
- R4. Quem cria tópicos (`KafkaExperimentConfig` no consumer e `TopicResetter` no producer) monta a lista com `ExperimentTopic.values()`, sem citar braços pelo nome.

### Producer (`load-producer`)

- R5. O braço `round-robin` é publicado sem chave por um producer com `partitioner.class=org.apache.kafka.clients.producer.RoundRobinPartitioner`. Os outros dois usam o producer com a configuração atual (`linger.ms=5`, `batch.size` padrão): o `by-type-status` com chave, o `kafka-default` sem chave e sem particionador configurado.
- R6. A carga é definida por `--rate` (eventos por segundo em cada tópico, padrão 100) e `--duration` (padrão `10m`). O `--events` deixa de existir. Cada evento gerado é enviado aos tópicos alvo no mesmo instante, e os envios são espaçados de forma uniforme (o evento *i* sai em `início + i/rate`). Se o producer atrasar, envia os eventos pendentes sem pular nenhum e registra no log o maior atraso.
- R7. Com `--duration=0s`, o producer só recria os tópicos (se `--reset-topics=true`) e encerra, sem publicar nada.
- R8. O producer não guarda um objeto por envio: o histograma de partições é atualizado no callback, e a memória não cresce com a duração da rodada.
- R9. O `--target` aceita `round-robin`, `by-type-status`, `kafka-default` e `all`. O padrão é `all`. Um valor inválido continua falhando no startup.
- R10. No fim, o log traz por tópico: eventos publicados, partições usadas, mínimo, máximo, média e fator máx/média, e o maior atraso do envio em relação ao agendado.
- R11. A distribuição que o Kafka produzir é o resultado do experimento. Se o round-robin ou o sticky não ocuparem as 100 partições de forma uniforme (por exemplo, pelo KAFKA-9965, em que o `RoundRobinPartitioner` pula partições quando abre um lote novo), o resultado é registrado como medido, sem correção no código.

### Consumer (`consumer`)

- R12. Um listener por braço, com id igual ao nome do braço, group `partitioning-lab.<braço>` e a mesma concorrência dos outros. Os três sobem parados, como hoje.
- R13. O `POST /experiment/start?group=` aceita `round-robin`, `by-type-status`, `kafka-default` e `all`. O padrão é `all`. Qualquer outro valor responde 400 com `ProblemDetail`, cujo `detail` lista os valores aceitos.
- R14. As métricas e o monitor de lag passam a valer para os três braços, com tag `group=<braço>`.
- R15. O timer `experiment.event.latency{group}` passa a registrar `fim do processamento − timestamp do registro Kafka`. Registros sem timestamp (valor negativo) não entram no timer.
- R16. O timer publica um histograma com `maximumExpectedValue` de 30 min, para o Grafana calcular percentis com `histogram_quantile` sem que as latências longas do `by-type-status` caiam todas no bucket `+Inf`.
- R17. O `/experiment/status` ganha, por braço, `latencyP50Ms`, `latencyP95Ms`, `latencyP99Ms` e `latencyMaxMs`. Os valores cobrem todas as mensagens processadas desde o start do braço, e não uma janela deslizante. O erro relativo é de no máximo 1%. Antes do primeiro evento processado, os campos são `null`.
- R18. O status ganha, por braço, `maxPartitionLagPeak`: o maior `maxPartitionLag` visto desde o start. É a maior fila que uma única partição chegou a ter.
- R19. Com produção contínua, o lag pode chegar a zero no meio da rodada, e então o `state` vira `DRAINED` e o `drainSeconds` é preenchido cedo. Esses campos ficam como estão, mas não marcam o fim da rodada. Quem decide o fim é o script (R21).

### Script, dashboard e comparativo

- R20. O `scripts/run-scenario.sh` aceita `RATE` (padrão 100) e `DURATION` (padrão `10m`). Os padrões passam a ser `PROCESSING_COST=500ms`, e `<threads>` continua sendo o primeiro argumento (a rodada desta spec usa 100). O terceiro argumento (segunda instância) é recusado com uma mensagem dizendo que ele está fora desta bateria.
- R21. A sequência do script é:
  1. espera os groups `partitioning-lab.round-robin`, `partitioning-lab.by-type-status` e `partitioning-lab.kafka-default` ficarem sem membros;
  2. recria os tópicos (`--duration=0s`);
  3. sobe o consumer e faz o start com `group=all`;
  4. espera a atribuição estabilizar: os três braços com as 100 partições atribuídas e sem mudança por 10 s;
  5. roda o producer com `--reset-topics=false --rate=$RATE --duration=$DURATION`;
  6. quando o producer termina, espera o `totalLag` dos três braços chegar a zero, com todos os eventos processados (`processed >= totalEvents`, porque o contador inclui reentregas), até o limite de `DURATION` + 30 min, contados do fim da produção. Se o limite estourar, grava `TIMEOUT` no `producer.txt` e segue para a coleta;
  7. grava em `tailSeconds.txt`, por braço, o tempo entre o fim do producer e o lag zerar.
- R22. Durante as etapas 5 e 6, o script grava a cada 5 s, em `lag.csv`, uma linha por braço com: segundos desde o início da produção, braço, `totalLag` e `maxPartitionLag`.
- R23. O dashboard do Grafana mostra os três braços em todos os painéis por braço e ganha um painel de P50/P95/P99 de latência por braço.
- R24. Um gerador em Java, executado como arquivo-fonte (`java scripts/Comparativo.java <pasta do resultado>`), lê da pasta:
  - `producer.txt`: linha por tópico com publicados, partições usadas, mínimo, máximo, média e fator, como o log do R10;
  - `threads.txt`: `porta thread total` por linha, como hoje;
  - `lag.csv`: o formato do R22;
  - `status.json`: a resposta do `/experiment/status`;
  - `tailSeconds.txt`: `braço segundos` por linha.

  E gera:
  - `comparativo.gif`: o lag de cada braço ao longo do tempo, num único gráfico com eixos fixos, legenda, rótulos diretos e uma linha marcando o fim da produção;
  - `comparativo.md`: uma tabela por braço com: partições usadas, fator máx/média, eventos por thread (mínimo e máximo), maior fila numa partição, latência P50/P95/P99/máxima e tempo para zerar o lag depois da produção.
- R25. As cores do gráfico seguem a paleta categórica da skill de visualização, em ordem fixa. O braço também é identificado pelo rótulo, e não só pela cor.

### Testes e documentação

- R26. TDD por task. Os testes seguem o `CODING_STANDARDS`.
- R27. A lógica do `RoundRobinPartitioner` é verificada sem broker: aplicado a 10.000 eventos numa topologia de 100 partições, cada partição recebe 100 eventos. Esse teste prova a configuração e a lógica do particionador, e não a distribuição do producer real, que depende do caminho de lotes. A distribuição real é a medida na rodada (R10, R24).
- R28. O ritmo do producer é verificado sem broker, com relógio controlado: com `rate=10` e `duration=2s`, ele envia 20 eventos por tópico, nos instantes agendados. Um atraso faz os pendentes saírem sem perda.
- R29. A latência do consumer é verificada com um registro de timestamp conhecido e um relógio controlado: o timer recebe exatamente `fim − timestamp`.
- R30. O teste de componente cobre os três braços com carga pequena (no máximo 300 eventos por tópico e custo `0ms`): todos processam tudo, e o status traz percentis e `maxPartitionLagPeak`. Ele roda nos dois protocolos e termina em até 2 min por protocolo.
- R31. O README passa a descrever os três braços, a hipótese, o `all`, `RATE`/`DURATION`, a regra de uma thread por partição, o comparativo e os campos novos do status.

## Critérios de aceitação

- CA1. O contrato tem os três braços com estratégia e tópico, e os criadores de tópico usam `ExperimentTopic.values()`. Não sobra referência a `balanced` no código, nos testes, no script ou no dashboard. (R1–R4)
- CA2. O producer publica `round-robin` sem chave e com o `RoundRobinPartitioner`, e `kafka-default` sem chave e sem particionador configurado. O teste de R27 passa. (R5, R27)
- CA3. O producer publica por taxa e duração, sem perder eventos quando atrasa. Com `--duration=0s`, só recria os tópicos. O teste de R28 passa. (R6, R7, R28)
- CA4. `--target` e `group=` aceitam os quatro valores, e o padrão é `all`. Um valor inválido falha no startup (producer) ou responde 400 (consumer). (R9, R13)
- CA5. A latência é `fim − timestamp do Kafka`. O teste de R29 passa. (R15, R29)
- CA6. O `/actuator/prometheus` expõe `experiment_event_latency_seconds_bucket{group=...}` para os três braços, com buckets finitos acima de 10 min. (R16)
- CA7. Os percentis e o máximo do status cobrem a rodada inteira, com erro de no máximo 1% contra o valor exato num teste unitário com valores conhecidos. O `maxPartitionLagPeak` guarda o pico, e não a última leitura. (R17, R18)
- CA8. Com 3 braços e carga pequena, o teste de componente mostra os três processando tudo, com métricas, percentis e pico de fila por braço, nos dois protocolos. (R12, R14, R17, R18, R30)
- CA9. `RATE=100 DURATION=10m scripts/run-scenario.sh 100 uniform` segue a sequência do R21, grava `lag.csv` e `tailSeconds.txt`, e o producer termina sem erro de memória. Rodar `java scripts/Comparativo.java` nessa pasta gera o GIF e a tabela. (R20–R22, R24)
- CA10. O dashboard carrega no Grafana com os três braços e o painel de percentis. (R23)
- CA11. Uma rodada de 10 min a 100 eventos/s por tópico, com 100 threads por braço e 500 ms de custo, é gravada em `docs/results/round-robin-continuo/100-uniform/`, com GIF e tabela. O README cita o resultado, confirmando ou refutando a hipótese com os números medidos. (R20–R24, R31)
- CA12. Com Docker disponível, `gradlew.bat clean check --rerun-tasks` passa sem nenhum teste pulado. Um teste pulado reprova este critério.

## Casos de erro

- `--target` ou `group` inválido: o producer falha no startup, e o consumer responde 400.
- `--rate` menor ou igual a zero, ou `--duration` negativa: o producer falha no startup com mensagem dizendo o valor aceito.
- Terceiro argumento no script: o script encerra com mensagem e não inicia a rodada.
- Um braço sem eventos processados: os percentis são `null`, e o comparativo mostra "—".
- Pasta de resultado sem algum dos arquivos do R24: o gerador encerra com uma mensagem que nomeia o arquivo que falta. Arquivo com linha fora do formato: o gerador encerra com uma mensagem que nomeia o arquivo e a linha.
- O lag não zera dentro do limite do R21: o script registra `TIMEOUT` e coleta os resultados mesmo assim. No comparativo, o tempo para zerar o lag aparece como "> limite".
- Sem Docker, os testes de componente são pulados, e o CA12 não pode ser dado como cumprido.

## Fora de escopo

- Chegadas irregulares (Poisson ou rajadas). A taxa é uniforme, para a rodada ser reproduzível.
- Segunda instância do consumer e rebalance durante a rodada (D7).
- Manter a pré-carga por número de eventos, manter o `balanced` como braço ou reprocessar as baterias antigas.
- Garantir ordem por chave nos braços sem chave.
- Corrigir ou contornar desvios de distribuição dos particionadores do Kafka (R11).
- Mudar o `state`/`drainSeconds` do status para o modo contínuo (R19).

## Entrega

- Branch `particionamento-round-robin`, criada a partir da `main` (D8). Um commit por task, com autorização explícita e conferindo o stage antes. Push e PR só com autorização.
