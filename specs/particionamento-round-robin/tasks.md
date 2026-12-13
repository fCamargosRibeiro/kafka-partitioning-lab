# Tasks: particionamento round-robin com produção contínua

Spec: [spec.md](spec.md). Cada task começa pelo teste que falha, recebe a menor mudança que o faz passar e vira um commit na branch `particionamento-round-robin`, com autorização explícita e conferindo o stage antes. No fim de cada task, `gradlew.bat check` passa com Docker e com os testes de componente executados.

## T1. Três braços no contrato, no producer e no consumer

Regras: R1–R4, R9, R12–R14. Critérios: CA1 (código e testes), CA4.

Seam confirmado com o usuário: só o teste de componente. Os testes existentes foram apenas adaptados aos valores novos.

- [x] Teste (vermelho): os dois testes de componente fazem o start com `group=all` e exigem os grupos `round-robin`, `by-type-status` e `kafka-default` drenados no status. Falhou no código atual com 400 no `POST /experiment/start?group=all`.
- [x] Contrato: `ExperimentTopic` com `ROUND_ROBIN`, `BY_TYPE_STATUS` e `KAFKA_DEFAULT`, com a estratégia de cada braço no enum novo `PartitioningStrategy` (`KEY_HASH`, `ROUND_ROBIN`, `CLIENT_DEFAULT`). Nos braços sem chave, a chave é nula. `Topics` com as três constantes, sem o `BALANCED`.
- [x] Consumer: três listeners com `autoStartup=false`, o `KafkaExperimentConfig` criando os tópicos a partir de `ExperimentTopic.values()`, e o controller com `all` no lugar de `both`. No producer, o `--target` aceita `all` e esse é o padrão.
- [x] Testes adaptados: `ExperimentTopicTest`, `DrainMonitorTest`, `ExperimentServiceTest`, `ServiceOrderServiceTest`, `ExperimentControllerTest` (`all` no lugar de `both`, e o `detail` com os quatro valores) e `TopicResetterTest` (três tópicos e três criações). O caso do `PartitionOccupancyTest` que verificava a chave por id da ordem foi removido junto com o braço `balanced`.
- [x] `gradlew.bat check` com Docker: 36 testes, 0 falhas, 0 pulados, com os 2 testes de componente executados. Script, dashboard e README ainda citam `balanced`/`both` e serão atualizados nas tasks T7, T8 e T10.

## T2. Producer round-robin

Regras: R5, R27. Critério: CA2.

Seam confirmado com o usuário: `ArmTemplates.templateFor(ExperimentTopic)`, em testes unitários sem Spring e sem broker. O `LoadRunner` só delega e fica coberto pelo teste de componente (T6).

- [x] Teste (vermelho): o producer do braço `round-robin` é configurado com `partitioner.class=RoundRobinPartitioner`, e o template padrão não tem particionador configurado. Falhou na compilação, porque o `ArmTemplates` não existia.
- [x] Teste: o `RoundRobinPartitioner` aplicado a 10.000 eventos numa topologia de 100 partições, sem broker, põe 100 eventos em cada partição. O particionador é lido da configuração do template do round-robin. Passou de primeira, porque a configuração já tinha entrado no teste anterior.
- [x] Implementação: um segundo `KafkaTemplate` para o round-robin, no `ArmTemplates`. O envio escolhe o template pela estratégia do braço, e a chave continua vindo do `ExperimentTopic`.
- [x] Correções da revisão: os dois `KafkaTemplate` viraram beans no `ArmTemplatesConfig`, para o Spring fechar o producer do round-robin no shutdown. O `ArmTemplatesConfigTest` (suíte de integração, com `ApplicationContextRunner` e sem broker) é o teste de regressão. O teste de componente passou a publicar o round-robin com o `RoundRobinPartitioner` e a exigir mais de 30 partições.
- [x] `gradlew.bat check --rerun-tasks` com Docker: 40 testes, 0 falhas, 0 pulados, com os 2 testes de componente executados. T1 e T2 entraram num único commit (`8c07107`).

## T3. Producer por taxa e duração

Regras: R6–R8, R10. Critério: CA3.

Seams confirmados com o usuário: `PacedPublisher.publish(topics, generator, rate, duration)`, com `Ticker` e `EventSender` falsos, e o construtor do `LoadProperties`. Os dois em testes unitários, sem Spring e sem broker. O `KafkaEventSender` (envio e histograma no callback) e o `SystemTicker` ficam cobertos pela rodada de fumaça e pelo teste de componente (T6).

- [x] Teste (vermelho): com relógio controlado, `rate=10` e `duration=2s` geram 20 envios por tópico, nos instantes `i/rate`, com o mesmo evento em cada tópico. Falhou na compilação, porque o `PacedPublisher` não existia.
- [x] Teste: um atraso no meio da rodada faz os eventos pendentes saírem em seguida, sem perda, e o maior atraso é registrado. Falhou na compilação, porque o resumo ainda não tinha o `maxDelay`.
- [x] Teste: com `duration=0s`, nada é publicado. Passou de primeira, porque a conta de eventos já dava zero. `rate <= 0` ou duração negativa falham no construtor do `LoadProperties`, que o binding chama no startup. Falhou na compilação, porque o construtor ainda recebia `events`.
- [x] Implementação: o `--events` sai, e entram `--rate` (padrão 100) e `--duration` (padrão `10m`). O histograma é atualizado no callback, sem guardar os futures, e uma falha de envio é contada e faz o producer terminar com erro. O log de fim tem publicados, ocupação e maior atraso por tópico.
- [x] Fumaça contra o broker do `compose.yaml`, com `--rate=50 --duration=5s`: 250 eventos por tópico. O `round-robin` usou 100/100 partições (fator 1,20), o `by-type-status` 29/100 (6,80) e o `kafka-default` 4/100 (36,00). Maior atraso: 96 ms.
- [x] `gradlew.bat check` com Docker: 47 testes, 0 falhas, 0 pulados. O script e o README ainda usam `--events` e serão atualizados nas tasks T7 e T10.

## T4. Latência pelo timestamp do Kafka, com histograma

Regras: R15, R16, R29. Critérios: CA5, CA6.

Seams confirmados com o usuário: `ServiceOrderService.handle(topic, record)`, com `Clock.fixed` e registro de timestamp conhecido, e o timer do `ServiceOrderMetrics` num registry. Os dois em testes unitários, sem Spring.

- [x] Teste (vermelho): um registro com timestamp conhecido, processado com relógio controlado, gera no timer exatamente `fim − timestamp`. Um timestamp negativo não gera amostra. Falhou na asserção: a latência ainda vinha do `producedAt` (4 ms contra 1.500 ms), e o registro sem timestamp gerava amostra.
- [x] Teste (vermelho): o registro publica buckets de `experiment.event.latency` com limite finito acima de 10 min. O teste usa o `PrometheusMeterRegistry` e lê o texto do scrape, como o `/actuator/prometheus`. O `SimpleMeterRegistry` não gera buckets de histograma de percentis (não tem percentis agregáveis), por isso o `micrometer-registry-prometheus`, que já era `runtimeOnly`, passou a valer também nos testes unitários. Falhou na asserção sem a configuração do histograma.
- [x] Implementação: `ServiceOrderMetrics` recebe um `Clock` (bean `Clock.systemUTC()` no `ServiceOrderKafkaConfig`) e o timestamp do registro, e o timer tem histograma com `maximumExpectedValue` de 30 min.
- [x] Correções da revisão: o teste de buckets passou a verificar os três braços, como pede o CA6 (passou de primeira, porque a configuração já valia para todos). No `PacedPublisher` da T3, a contagem de eventos e o instante agendado estouravam o `long` com taxa alta e duração longa (10.000/s por 30 dias publicava 0 eventos). As duas contas separam segundos e resto, e os testes de regressão chamam `eventCount` e `offsetNanos` direto, porque o loop não chega a esses índices num teste. A diferença de relógio entre producer e consumer não foi tratada: a spec assume os dois na mesma máquina.
- [x] `gradlew.bat check --rerun-tasks` com Docker: 53 testes, 0 falhas, 0 pulados, com os 2 testes de componente executados.
## T5. Percentis, máximo e pico de fila no status

Regras: R17, R18. Critério: CA7.

Seams confirmados com o usuário: `LatencyRecorder` (percentis e máximo) e `DrainMonitor.status()`/`monitor()`, no `DrainMonitorTest` existente. Os dois em testes unitários, sem Spring. Os percentis vêm do HdrHistogram, por escolha do usuário (spec D9).

- [x] Teste (vermelho): com valores conhecidos (1..10.000 ms), P50, P95 e P99 ficam a até 1% do percentil exato por posição, e o máximo é exato, inclusive quando não cai no limite de um bucket. Sem amostras, o snapshot é vazio. Falhou na compilação, porque o `LatencyRecorder` não existia.
- [x] Teste (vermelho): o status traz os percentis e o máximo do `ServiceOrderComponent.latency(topic)`, e `null` sem amostras. Falhou na compilação, porque o status ainda não tinha os campos.
- [x] Teste (vermelho): uma latência negativa (timestamp à frente do relógio do consumer) é ignorada, como no timer. Falhou com a exceção do HdrHistogram para valor negativo, que derrubaria o processamento da mensagem.
- [x] Teste (vermelho): o `DrainMonitor` guarda em `maxPartitionLagPeak` o maior `maxPartitionLag` desde o start, mesmo depois de o lag cair. Um novo start zera o pico, e o lag antes do start não conta. Falhou na compilação, porque o campo não existia.
- [x] Implementação: um `LatencyRecorder` por braço no `ServiceOrderMetrics` (`SynchronizedHistogram` com 2 dígitos significativos e máximo exato à parte), `latency(topic)` no `ServiceOrderComponent` com o record `LatencySnapshot` no `api/`, e os cinco campos novos no fim do `ArmStatusResponse`.
- [x] `CODING_STANDARDS` §8: os campos de latência entraram entre os campos nulos do contrato JSON.
- [x] Correções do code review (2026-12-13), cada uma com teste de regressão que falhou antes:
  - P99 acima do máximo e percentis fora de ordem: o `LatencyRecorder` troca o `SynchronizedHistogram` + `AtomicLong` por um `Histogram` e um máximo sob o mesmo lock, e limita cada percentil ao máximo exato. Falhou com todas as amostras em 10.001 ms (P99 no topo do bucket, acima do máximo).
  - Latência sem zerar num novo start, ao contrário do pico e do drain: um container parado por erro pode receber outro start, e o R17 conta "desde o start do braço". O `markStarted` do `DrainMonitor` chama o novo `ServiceOrderComponent.resetLatency(topic)`. Falhou na verificação da chamada e no snapshot vazio depois do reset.
  - Pico com lag de antes do start: o `refresh()` captura o `startedAt` antes de ler os offsets e só atualiza o pico se ele ainda for o mesmo, sob o lock do `markStarted`. Falhou com um start no meio da leitura (pico 5.000 em vez de 0).
- [x] `gradlew.bat check` com Docker: 67 testes, 0 falhas, 0 pulados, com os 2 testes de componente executados.

## T6. Teste de componente com os três braços

Regras: R30. Critério: CA8.

Seam: o teste de componente, o mesmo confirmado na T1.

- [x] Os dois testes de componente publicam no máximo 300 eventos por tópico, com custo `0ms`, e verificam, por braço: tudo processado, percentis preenchidos e `maxPartitionLagPeak` > 0. O `@Timeout` de 2 min limita só o método de teste, sem a subida do container e do contexto Spring; o limite de 2 min por protocolo do R30 é conferido pelo tempo total medido abaixo. As verificações passaram de primeira, porque o comportamento entrou na T5.
- [x] Duas execuções seguidas dos testes de componente, com Docker: 9,6 s e 10,9 s no clássico, 24,9 s nas duas no KIP-848.
- [x] `gradlew.bat check` com Docker: 67 testes, 0 falhas, 0 pulados.
- [x] Correções do code review (2026-12-13, segunda rodada), cada uma com teste de regressão que falhou antes:
  - `drainSeconds` gravado por uma leitura anterior ao start: o drain usava o campo `startedAt` relido, e não o capturado antes da leitura. Pico e drain passam a ser atualizados juntos no `updateRun`, sob o lock do `markStarted`, só se o start ainda for o mesmo. Falhou com commits já no fim e um start no meio da leitura (`DRAINED` em vez de `RUNNING`).
  - `--duration=` vazio derrubava o startup com `NullPointerException` no construtor do `LoadProperties`. Agora falha com `IllegalArgumentException` e mensagem dizendo o valor aceito. Falhou com o NPE.
  - O comentário do `@Timeout` e esta task deixavam de dizer que ele não cobre a subida do container e do contexto.
  - Apontado, mas não alterado: um pico 0 intermitente no teste de componente com o monitor a 500 ms. O teste já usa `experiment.monitor.interval=200ms`.

## T7. Script da rodada contínua

Regras: R20–R22. Critério: CA9 (script).

Seam: o próprio script, verificado pela rodada de fumaça contra o broker do `compose.yaml`.

- [x] `RATE`, `DURATION` e `PROCESSING_COST=500ms` como padrões, e recusa do terceiro argumento. Sem argumentos suficientes ou com `DURATION` fora do formato `s`/`m`/`h`, o script também encerra com mensagem, porque o limite da cauda depende dos segundos da duração.
- [x] `members()` com os três groups novos.
- [x] Sequência do R21: recriar os tópicos (`--duration=0s`), subir o consumer, start com `all`, esperar as 300 partições com dono e sem mudança por 10 s (`kafka-consumer-groups.sh --describe`), produzir, esperar o lag zerar com `processed == totalEvents` até `DURATION` + 30 min, e gravar `tailSeconds.txt`. Um braço que não zera no limite fica fora do `tailSeconds.txt`, e o `TIMEOUT` fica no `producer.txt`.
- [x] `lag.csv` a cada 5 s durante a produção e a cauda, com cabeçalho e o tempo contado a partir da linha `Carga:` do log do producer.
- [x] Os jars são gerados a cada rodada, e o producer roda pelo jar, não pelo `bootRun`, para o início da produção não incluir a compilação. A pasta padrão passa a ser `round-robin-continuo` (com o sufixo do protocolo fora do clássico), para não sobrescrever as baterias antigas em `docs/results/`.
- [x] Rodada curta de fumaça (`RATE=20 DURATION=30s`, 100 threads) gerou os cinco arquivos: `round-robin` em 100/100 partições (fator 1,00), `by-type-status` em 29/100 (6,33), `kafka-default` em 9/100 (12,67). Cauda: 2 s, 2 s e 34 s. A pasta da fumaça foi apagada.
- [x] `gradlew.bat check --rerun-tasks` com Docker: 69 testes, 0 falhas, 0 pulados.
- [x] Correções do code review (2026-12-13, terceira rodada). As funções puras do script foram para `scripts/scenario-functions.sh`, testadas por `scripts/scenario-functions-test.sh` (fora do `gradlew check`, rodar com `bash`). Cada correção tem um teste de regressão que falhou antes:
  - `DURATION=1m30s`, `500ms` ou `08m` passavam pelo filtro do `to_seconds` e só derrubavam o script na cauda, depois de toda a produção, com o consumer ainda no ar. Agora só número e uma unidade (`^[0-9]+[smh]$`), com o número em base 10. Falhou com `1m30`, `500m` e `08m` recusada.
  - Uma reentrega (rebalance com ack por lote) põe o `processed` acima do `totalEvents`, e o braço nunca terminava a cauda. O fim passou a ser `processed >= totalEvents`. Falhou com `processed` 1.003 para 1.000 eventos. O R21 da spec foi atualizado, com aprovação do usuário.
  - Uma resposta fora do formato do status era repassada crua para as comparações numéricas. Agora ela é descartada. E se o consumer para de responder durante a cauda, o script registra no `producer.txt` e segue para a coleta, em vez de esperar até `DURATION` + 30 min. Falhou com a linha crua. Fumaça: o consumer morto à força na cauda foi detectado em 8 s.
  - Uma saída com erro depois de o consumer subir deixava o JVM na 8080. Um `trap` na saída encerra o consumer, o producer e o amostrador. Fumaça: o script foi encerrado com o consumer no ar, e não sobrou JVM nem porta ocupada.
  - `LoadRunner` (T3): um `send` que lança na hora pulava o `flush` e o resumo por tópico. Agora ele descarrega e resume antes de relançar, e uma falha do `flush` entra como suprimida. Teste novo: `LoadRunnerTest`, que falhou sem o `flush`.
  - `ArmTemplatesConfig`: um comentário registra que os dois beans fazem o `kafkaTemplate` do Boot recuar, e que as propriedades `spring.kafka.template.*` não valem para eles.
- [x] `gradlew.bat check` com Docker: 71 testes, 0 falhas, 0 pulados. Fumaça `RATE=20 DURATION=30s` com os cinco arquivos e cauda de 2 s, 2 s e 35 s.

## T8. Dashboard

Regras: R23. Critério: CA10.

Seam: o próprio dashboard, verificado no Grafana e no Prometheus do `compose.yaml`.

- [x] Painéis por braço para os três braços (throughput por thread, processados por partição e lag por partição), e o painel de P50/P95/P99 com `histogram_quantile(q, sum by (group, le) (rate(experiment_event_latency_seconds_bucket[30s])))`. Os painéis por thread e por partição ficam lado a lado, um por braço, sem legenda (100 séries cada).
- [x] O Grafana carregou a versão 2 do dashboard (16 painéis, `GET /api/dashboards/uid/partitioning-experiment`), sem erro no log.
- [x] Rodada curta de fumaça (`RATE=20 DURATION=60s`, 100 threads, pasta descartável e apagada depois): as expressões dos painéis, consultadas no Prometheus sobre o intervalo da rodada, trouxeram 3 séries nos percentis e na latência máxima e 100 séries nos painéis por thread e por partição. P50 de pico: 0,49 s no round-robin, 0,52 s no by-type-status e 58 s no kafka-default.

## T9. Comparativo

Regras: R24, R25. Critério: CA9 (comparativo).

Seam: o gerador executado sobre a pasta de exemplo `scripts/testdata/comparativo/100-uniform` e sobre variações dela, em `scripts/comparativo-test.sh`. Como o `scenario-functions-test.sh`, ele fica fora do `gradlew check` e roda com `bash`.

- [x] Teste (vermelho): `comparativo.md` igual ao `comparativo-esperado.md` escrito à mão, GIF animado (`GIF89a` com `NETSCAPE2.0`), cada um dos cinco arquivos ausente encerrando com o nome dele, uma linha inválida em cada arquivo encerrando com o arquivo e a linha, "—" nos percentis de um braço sem eventos e "> limite" num braço fora do `tailSeconds.txt` com `TIMEOUT`. Falhou nos 14 casos, porque o `Comparativo.java` não existia.
- [x] Implementação: `scripts/Comparativo.java`, executado como arquivo-fonte e sem dependências (regex sobre os formatos do script). A tabela tem uma coluna por braço. Latência abaixo de 1 s fica em ms, e acima em segundos com uma casa.
- [x] `comparativo.gif` animado, a pedido do usuário (a R24 não pede animação): as linhas crescem com eixos fixos (até 120 quadros, 100 ms cada, e 4 s no último), com legenda, rótulos diretos na ponta (afastados quando se sobrepõem, com uma marquinha da cor do braço), linha de fim da produção e o relógio da rodada. As cores são os slots 1–3 da paleta categórica clara da skill (azul, laranja e água), na ordem do `ExperimentTopic`. O validador da paleta não rodou, porque não há Node na máquina; o `palette.md` da skill dá esses três slots como aprovados par a par. Conferido quadro a quadro em PNG.
- [x] O fim da produção não estava em nenhum dos cinco arquivos: o script passa a gravar `fim da produção em Ns` no `producer.txt`, na escala do `lag.csv`.
- [x] Fumaça `RATE=20 DURATION=30s` seguida do gerador: tabela e GIF gerados com os dados reais (P99 de 515 ms no `round-robin`, 2,3 s no `by-type-status` e 33,5 s no `kafka-default`). A pasta da fumaça foi apagada.
- [x] `gradlew.bat check` com Docker: 71 testes, 0 falhas, 0 pulados. `scenario-functions-test.sh` e `comparativo-test.sh` passam.

## T10. Rodada de 10 min e README

Regras: R31. Critério: CA11.

- [x] Rodada `RATE=100 DURATION=10m scripts/run-scenario.sh 100 uniform` (2026-12-13), gravada em `docs/results/round-robin-continuo/100-uniform/`, com o comparativo. O producer terminou sem erro (60.000 eventos por tópico, maior atraso de 169 ms), e os três braços zeraram o lag dentro do limite, sem `TIMEOUT`. Resultado: P99 de 531 ms no `round-robin`, 181,2 s no `kafka-default` e 1.253,4 s no `by-type-status`. Maior fila numa partição: 1, 668 e 2.975. Lag zerado 1 s, 131 s e 1.476 s depois da produção.
- [x] README reescrito no topo: hipótese, os três braços, uma thread por partição, carga abaixo da capacidade, o resultado com a tabela, o GIF e a leitura (hipótese confirmada), `RATE`/`DURATION`, `all`, os arquivos da rodada, o comparativo, os campos novos do status e os testes em bash. A bateria `balanced` x `by-type-status` virou a seção "Bateria anterior", com o texto e os números intactos e o aviso de que os comandos dela não existem mais. O `docs/README.md` ganhou a pasta `round-robin-continuo`.
- [x] Correção encontrada na rodada (T9): os eventos por thread saíam sem separador de milhar (`0–4073`), ao contrário das outras linhas da tabela. O teste de regressão no `comparativo-test.sh` usa totais acima de mil e falhou antes da correção. O comparativo da rodada foi gerado de novo, e a tabela do README foi atualizada.

## T11. Métricas por braço no teste de componente

Regras: R14, R30. Critério: CA8 (métricas). Achado da revisão geral: o teste de componente só conferia o `/experiment/status`.

Seam confirmado com o usuário: o teste de componente existente (os dois protocolos), lendo o `MeterRegistry` do contexto depois que os braços zeram o lag.

- [x] Teste: para cada braço, `experiment.events.processed{group}` com 100 séries que somam 300, `experiment.event.latency{group}` com 300 amostras, `experiment.lag.total{group}` em 0 e 100 séries de `experiment.partition.lag{group}`. Passou de primeira, porque as métricas já existiam. Prova de que ele pega uma falha:
  - Sem a tag `group` no contador de processados, o teste falhou, mas antes das asserções novas. Os três braços passaram a dividir o contador, e o `processed` do status, que soma esses contadores, mostrou 900.
  - Sem a tag `group` no timer de latência, que o status não lê, a asserção nova falhou: `MeterNotFoundException` para `experiment.event.latency` com `group=round-robin`.
  - As duas mudanças foram desfeitas.
- [x] `gradlew.bat check --rerun-tasks` com Docker: 71 testes, 0 falhas, 0 pulados. Testes de componente: 9,2 s no clássico e 19,4 s no KIP-848. `scenario-functions-test.sh` e `comparativo-test.sh` passam.
- [x] Nomes de teste em inglês, a pedido do usuário: o CODING_STANDARDS §2 e §4 passa a usar `given<Context>_when<Action>_then<Outcome>`, e os 70 métodos de teste foram renomeados. Só os nomes mudaram.

## Fechamento

Critérios: CA1, CA12.

- [x] Nenhuma referência a `balanced` (nem a `both` ou `--events`) no código, nos testes, nos scripts ou no dashboard. Ela só aparece em material histórico: `docs/results/`, `docs/evidence/`, as specs antigas, o `docs/README.md` e o `docs/results-summary.csv` (que descrevem as baterias antigas) e a seção "Bateria anterior" do README.
- [x] `gradlew.bat clean check --rerun-tasks` com Docker (2026-12-13): 32 tarefas executadas, 71 testes, 0 falhas, 0 pulados, com os 2 testes de componente executados. `scenario-functions-test.sh` e `comparativo-test.sh` passam.
- [x] Mudança no R21.6 (commit `96cf6c7`): o limite da cauda (`DURATION` + 30 min) passou a ser contado do fim da produção, como o script já fazia desde a T7. A mudança foi aprovada pelo usuário em 2026-12-13, na revisão geral.
- [x] Revisão geral (2026-12-13), em dois eixos, padrões e spec. Correções:
  - 9 métodos de teste com `naoDeve...` renomeados para `dado..._quando..._deve...` (CODING_STANDARDS §4). Só os nomes mudaram.
  - Comentários e descrições que ainda falavam em "dois braços" ou "pré-carga" atualizados: `ServiceOrderConsumer`, `ServiceOrderKafkaConfig`, `ServiceOrderEvent`, `application.properties` do consumer, `settings.gradle.kts` e as descrições dos módulos `consumer` e `load-producer`.
  - Exceções registradas no CODING_STANDARDS §8, com aprovação do usuário: as interfaces `Ticker` e `EventSender` (há uma chamada por elas no `PacedPublisher`, e elas permitem testar sem broker), a chave nula em `ExperimentTopic.key()` (R2) e os nomes em português em `scripts/` (R24).
  - `gradlew.bat check` depois dessas mudanças: 71 testes, 0 falhas, 0 pulados.
  - O teste de componente do CA8 não verificava as métricas com tag `group` dos três braços (R14): resolvido na T11.
- [x] Correções de uma segunda revisão, feita pelo usuário em outra sessão (2026-12-13, commit `fc2c351`), com testes:
  - `LoadRunner`: uma publicação interrompida (Ctrl+C, fim do contexto) devolve o flag de interrupção à thread antes do resumo e relança a exceção. Teste novo no `LoadRunnerTest`.
  - `run-scenario.sh`: a espera da cauda (`wait_tail`), o amostrador do `lag.csv` (`lag_sampler`, `stop_sampler`) e a contagem de membros (`count_members`) passaram para o `scenario-functions.sh`, com casos novos no `scenario-functions-test.sh`.
  - A contagem de membros só vale com o Kafka respondendo. Antes, um broker fora do ar contava como "nenhum membro", e a rodada começava assim mesmo. Agora o script encerra com mensagem.
  - Consumer fora do ar na cauda grava `TIMEOUT` no `producer.txt`, e o comparativo mostra "> limite" em vez de "—". O `status.json` fica com o último status lido, e não com uma resposta vazia.
  - O amostrador para sem gravar uma amostra em andamento depois do `stop_sampler`, e os PIDs já encerrados são esquecidos, para o `trap` de saída não matar um processo que reuse o número.
  - Javadoc do `ServiceOrderEvent`: o `id` não é chave de partição em nenhum braço, e o `producedAt` é só informativo.
  - `gradlew.bat check` com Docker: 72 testes, 0 falhas, 0 pulados. `scenario-functions-test.sh` e `comparativo-test.sh` passam.
