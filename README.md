# kafka-partitioning-lab

[English version](README.en.md)

Experimento com Kafka: **com processamento lento e fluxo contínuo, quanto a estratégia de particionamento pesa na latência?**

A hipótese veio de um caso real num sistema de Pix. Cada mensagem levava cerca de 500 ms para ser processada e o fluxo era alto. Quando várias mensagens seguidas caem na mesma partição, elas formam fila, e a última espera muito mais que a média. Trocar para round-robin espalha as mensagens, acaba com a fila e derruba a latência da cauda.

O domínio é o de um serviço de ordens de serviço. Cada evento tem um id, um tipo (5 valores) e um status (6 valores). Quatro tópicos idênticos, cada um com 100 partições e o seu próprio consumer group, recebem **os mesmos eventos, no mesmo instante**. Só o jeito de escolher a partição muda:

| Cenário | Como o producer envia | O que mostra |
|---|---|---|
| `round-robin` | sem chave, com o `RoundRobinPartitioner` | uma mensagem por partição, em rodízio: a fila mais curta possível |
| `kafka-default` | sem chave e sem particionador configurado (sticky uniforme, KIP-794) | o que acontece quando ninguém pensa em particionamento: o sticky fica numa partição até fechar um lote, e as mensagens chegam em rajadas na mesma partição |
| `by-type-status` | chave `tipo:status` (hash da chave) | 30 chaves ocupam no máximo 29 das 100 partições (duas chaves colidem), e as outras 71 nunca recebem mensagem |
| `kafka-default-small-batch` | como o `kafka-default`, com `batch.size=1024` (o padrão é 16 KB) | o mesmo sticky, com lotes menores: ele troca de partição a cada ~7 eventos de ~150 bytes, e não a cada ~100, e as rajadas encolhem |

A carga é contínua: o producer publica a uma taxa fixa (`RATE`, padrão 100 eventos/s por tópico) durante um tempo fixo (`DURATION`, padrão 10 min), com o consumer já ligado. Para cada mensagem, o consumer mede o tempo entre o timestamp do registro no Kafka e o fim do processamento.

Duas condições fazem o efeito aparecer:

- **Uma thread por partição.** Cada cenário roda com `CONCURRENCY=100`, como no Pix, que tinha muitos pods. Com 10 threads para 100 partições, cada thread junta as filas de 10 partições e o efeito some na média.
- **Carga abaixo da capacidade.** Com 500 ms por mensagem, cada thread processa 2 mensagens/s, e um cenário com 100 threads processa até 200/s. A taxa de 100/s ocupa 50% da capacidade. Nessa carga, só a distribuição explica uma fila longa. O `by-type-status`, com 29 partições, processa no máximo 58/s, e nele o lag cresce durante toda a rodada.

O experimento começou dentro do projeto [order-service](https://github.com/fCamargosRibeiro/order-service) (PR #1), comparando um cenário com chave de alta cardinalidade (`balanced`) e o `by-type-status` num drain com pré-carga. Essa bateria está em [Bateria anterior](#bateria-anterior-drain-com-pré-carga-balanced-x-by-type-status), com os resultados guardados em `docs/results/`.

## Resultado: produção contínua

Uma rodada de 10 min a 100 eventos/s por tópico (60 mil eventos em cada um), 100 threads por cenário, 500 ms por mensagem, distribuição uniforme e protocolo clássico. Os arquivos estão em [`docs/results/continuo-quatro-bracos/100-uniform/`](docs/results/continuo-quatro-bracos/100-uniform/).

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

![Lag total por cenário ao longo da rodada](docs/results/continuo-quatro-bracos/100-uniform/comparativo.gif)

**A hipótese se confirmou.** Com os mesmos eventos, a mesma taxa e o mesmo consumer:

- **`round-robin`: nenhuma fila.** Cada partição recebeu exatamente 600 eventos, e a maior fila numa partição foi de 1 mensagem. A latência é o próprio custo de processamento: P99 de 509 ms para 500 ms de custo. O lag zerou 1 s depois do fim da produção.
- **`kafka-default`: fila em rajadas, mesmo usando as 100 partições.** O sticky manda um lote inteiro (16 KB, ~100 eventos) para a mesma partição. A partição mais cheia recebeu 1.262 eventos em 600 s, mais que os 1.200 que uma thread processa nesse tempo. Nas rajadas, uma partição chegou a ter 444 mensagens na fila, e o lag do cenário ficou em torno de 5 mil durante a rodada. O P50 já é de 30 s, e o P99 de 128 s, **cerca de 250 vezes o do round-robin**.
- **`kafka-default-small-batch`: o mesmo sticky, com rajadas menores.** Com `batch.size=1024`, o lote fecha com ~7 eventos e o sticky troca de partição 14 vezes mais cedo. A distribuição ficou perto da uniforme: de 490 a 705 eventos por partição, fator 1,18. A maior fila caiu de 444 para 65 mensagens, o lag do cenário ficou em torno de 400, e o P99 caiu de 128 s para 9,7 s. Ainda é 19 vezes o do round-robin: mesmo pequenas, as rajadas formam fila numa partição atendida por uma thread só.
- **`by-type-status`: o teto de paralelismo vira backlog.** Com 29 partições ocupadas, o cenário processa no máximo 58 de 100 eventos/s, e o lag cresceu a rodada inteira, até ~27 mil mensagens. A partição com duas chaves recebeu 4.073 eventos, ou 2.036 s de trabalho para uma única thread. Depois que as outras partições esvaziam, só ela segura o lag, que é a cauda longa do gráfico depois dos 17 min. O lag levou 24 min para zerar depois da produção.

O fator máx/média explica a ordem dos quatro cenários: 1,00 no round-robin, 1,18 no kafka-default-small-batch, 2,10 no kafka-default e 6,79 no by-type-status. Com uma thread por partição, quem define a latência da cauda é a partição mais cheia, e não a média.

Neste experimento, o lote menor não custa requisições a mais ao broker. Com `linger.ms=5` e um evento a cada 10 ms por tópico, cada lote já sai com um evento só, e o `batch.size` muda apenas o momento em que o sticky troca de partição. Num fluxo maior, em que os lotes enchem antes do `linger.ms`, um `batch.size` menor manda mais requisições, e essa troca precisa ser medida. A distribuição do sticky também depende da taxa: numa rodada curta a 20 eventos/s, o `kafka-default` ocupou só 9 das 100 partições (fator 12,67), porque cada lote demora mais para fechar. Os números são de uma rodada, numa máquina só, e servem para comparar os cenários, não como benchmark absoluto.

### Rodada com três cenários

A primeira rodada contínua, antes do `kafka-default-small-batch`, teve os mesmos parâmetros e os três primeiros cenários, e a rodada de quatro cenários repetiu os números dela. Os arquivos estão em [`docs/results/round-robin-continuo/100-uniform/`](docs/results/round-robin-continuo/100-uniform/).

## Resultado: drain com pré-carga

A mesma pergunta numa situação diferente: em vez de uma fila que se forma ao longo do tempo, um backlog pronto. O producer publica 100 mil eventos em cada tópico com o consumer parado (2.000 eventos/s durante 50 s), e o start mede quanto cada cenário leva para zerar o lag. Cada mensagem custa 5 ms. São as configurações da [bateria anterior](#bateria-anterior-drain-com-pré-carga-balanced-x-by-type-status), agora com os quatro cenários: 15 rodadas, uma por configuração, numa máquina só. Os arquivos estão em `docs/results/drain-quatro-bracos-classic/`, `drain-quatro-bracos-kip848-heartbeat-1s/` e `drain-quatro-bracos-kip848-heartbeat-5s/`.

No drain, o piso de cada cenário é a thread mais carregada × 5 ms: uma thread processa no máximo 200 mensagens/s. A estabilização vai do start até a última mudança de atribuição de partições (`assignmentSettledSeconds`).

**1. Protocolo clássico** (`CooperativeStickyAssignor`). Drain em segundos, com a estabilização entre parênteses:

| Threads | Distribuição | round-robin | by-type-status | kafka-default | kafka-default-small-batch |
|---|---|---|---|---|---|
| 10 | uniform | 53,6 (0,3) | 88,7 (0,3) | 62,9 (6,6) | 55,0 (0,3) |
| 10 | skewed | 53,2 (0,4) | 100,6 (0,3) | 60,9 (0,3) | 54,6 (0,3) |
| 50 | uniform | 12,4 (1,2) | 37,8 (1,6) | 24,3 (7,7) | 13,5 (1,2) |
| 50 | skewed | 12,2 (1,1) | 76,5 (7,7) | 19,2 (1,2) | 13,6 (1,3) |

Mensagens na thread mais carregada, com as threads ociosas entre parênteses:

| Threads | Distribuição | round-robin | by-type-status | kafka-default | kafka-default-small-batch |
|---|---|---|---|---|---|
| 10 | uniform | 10.000 (0) | 16.812 (0) | 11.370 (0) | 10.415 (0) |
| 10 | skewed | 10.000 (0) | 19.038 (0) | 11.486 (0) | 10.314 (0) |
| 50 | uniform | 2.000 (0) | 6.766 (25) | 3.059 (0) | 2.294 (0) |
| 50 | skewed | 2.000 (0) | 12.998 (24) | 3.309 (0) | 2.278 (0) |

- **`round-robin`: o piso exato.** Cada partição tem 1.000 mensagens, e cada thread recebe exatamente 100/N partições: 10.000 mensagens com 10 threads (piso de 50 s) e 2.000 com 50 (piso de 10 s). O drain fica 6 a 24% acima do piso. São os mesmos números do `balanced` da bateria anterior (53,7 / 53,3 / 12,3 / 12,3 s): num drain, espalhar sem chave ou com uma chave de alta cardinalidade dá no mesmo.
- **`kafka-default-small-batch`: quase o piso.** Na pré-carga, o fator máx/média ficou entre 1,17 e 1,30. A thread mais carregada recebeu de 3 a 15% a mais que no round-robin, e o drain ficou pouco mais de 1 s acima.
- **`kafka-default`: as rajadas pesam com mais threads.** A 2.000 eventos/s, o sticky usou as 100 partições, mas com fator entre 1,71 e 2,28. Com 10 threads, cada thread soma 10 partições e as diferenças se compensam: drain 14 a 17% acima do round-robin. Com 50 threads, cada thread tem 2 partições, a mais cheia pesa, e o drain foi 1,6 a 2,0 vezes o do round-robin.
- **`by-type-status`: o teto de paralelismo.** Com 29 partições ocupadas, metade das 50 threads não recebe nada, e o drain não cai abaixo da partição mais cheia: 6.731 mensagens (~34 s) na distribuição uniforme e 12.133 (~61 s) na enviesada, com qualquer número de threads.

**2. Protocolo do KIP-848** (`GROUP_PROTOCOL=consumer`, assignor `uniform` do broker), com o heartbeat padrão do broker (5 s) e com 1 s. Drain em segundos, heartbeat 5 s → 1 s:

| Threads | Distribuição | round-robin | by-type-status | kafka-default | kafka-default-small-batch |
|---|---|---|---|---|---|
| 10 | uniform | 68,5 → 57,8 | 121,5 → 75,5 | 76,0 → 64,0 | 70,6 → 59,1 |
| 10 | skewed | 63,6 → 57,4 | 136,5 → 145,5 | 74,7 → 65,5 | 70,9 → 58,5 |
| 50 | uniform | 27,1 → 16,8 | 53,4 → 60,0 | 27,5 → 21,3 | 29,8 → 17,0 |
| 50 | skewed | 28,3 → 16,8 | 139,2 → 90,7 | 35,4 → 22,2 | 31,1 → 19,4 |

Estabilização em segundos, heartbeat 5 s → 1 s:

| Threads | Distribuição | round-robin | by-type-status | kafka-default | kafka-default-small-batch |
|---|---|---|---|---|---|
| 10 | uniform | 10,8 → 4,0 | 10,7 → 3,9 | 11,0 → 4,9 | 10,5 → 3,3 |
| 10 | skewed | 5,6 → 3,5 | 10,6 → 5,1 | 10,4 → 3,4 | 10,5 → 3,3 |
| 50 | uniform | 12,8 → 6,4 | 13,8 → 7,3 | 9,6 → 6,5 | 16,2 → 4,9 |
| 50 | skewed | 15,5 → 4,8 | 17,6 → 6,6 | 13,1 → 6,7 | 15,3 → 8,7 |

Mensagens na thread mais carregada do `by-type-status`, heartbeat 5 s / 1 s: 20.022 / 13.382 (10 threads, uniforme), 22.778 / 26.906 (10, enviesada), 6.731 / 10.101 (50, uniforme) e 23.853 / 16.017 (50, enviesada). Nos outros três cenários, a thread mais carregada ficou perto do clássico.

O padrão da bateria anterior se repete com os quatro cenários. A atribuição avança a cada heartbeat: com 5 s, os groups levaram ~6–18 s para estabilizar; com 1 s, ~3–9 s. Esse tempo entra direto no drain dos cenários bem distribuídos: com 50 threads, o round-robin caiu de ~28 s para 16,8 s e continua acima dos ~12 s do clássico, que estabiliza em ~1 s. No `by-type-status`, quem manda é a sorte do assignor do broker, que não conhece a carga das partições: com heartbeat de 1 s e 10 threads enviesada, ele juntou 26.906 mensagens numa thread, e o drain foi de 145,5 s, pior que com 5 s.

**3. Rebalance no meio do drain.** 10 threads, distribuição uniforme, e uma segunda instância (mais 10 threads em cada cenário) ligada em t+25 s:

| Protocolo | Cenário | Sem a 2ª instância (s) | Com a 2ª instância (s) | Mensagens 8080 / 8081 |
|---|---|---|---|---|
| clássico | `round-robin` | 53,6 | 54,2 | 50.000 / 50.000 |
| clássico | `by-type-status` | 88,7 | 71,9 | 57.699 / 42.301 |
| clássico | `kafka-default` | 62,9 | 60,9 | 53.135 / 46.865 |
| clássico | `kafka-default-small-batch` | 55,0 | 55,1 | 49.977 / 50.023 |
| KIP-848, heartbeat 5 s | `round-robin` | 68,5 | 60,1 | 56.000 / 44.000 |
| KIP-848, heartbeat 5 s | `by-type-status` | 121,5 | 86,9 | 65.743 / 34.257 |
| KIP-848, heartbeat 5 s | `kafka-default` | 76,0 | 66,5 | 54.726 / 45.274 |
| KIP-848, heartbeat 5 s | `kafka-default-small-batch` | 70,6 | 61,1 | 55.780 / 44.220 |
| KIP-848, heartbeat 1 s | `round-robin` | 57,8 | 55,2 | 64.000 / 36.000 |
| KIP-848, heartbeat 1 s | `by-type-status` | 75,5 | 96,0 | 71.790 / 28.210 |
| KIP-848, heartbeat 1 s | `kafka-default` | 64,0 | 56,2 | 65.746 / 34.254 |
| KIP-848, heartbeat 1 s | `kafka-default-small-batch` | 59,1 | 54,9 | 65.629 / 34.371 |

No clássico, o `round-robin` e o `kafka-default-small-batch` **não ganharam nada**, como o `balanced` na bateria anterior, e o `kafka-default` ganhou só 2 s. No `round-robin`, a instância nova fez exatamente metade das mensagens, e o drain ficou igual (53,6 s → 54,2 s). O `CooperativeStickyAssignor` deixa com cada consumer antigo metade das partições que ele tinha, e as que ficam já estavam drenadas: o backlog vai inteiro para a instância nova, e a capacidade total não muda. O `by-type-status` ganhou porque as partições quentes se espalharam por 20 threads (a mais carregada caiu de 16.812 para 10.151 mensagens). No KIP-848, a instância nova pegou de 28 a 45% das mensagens, e quase todos os cenários ganharam alguns segundos. A exceção foi o `by-type-status` com heartbeat de 1 s, que piorou: o assignor juntou 17.117 mensagens numa thread.

Ressalvas: cada configuração rodou uma vez, e entre rodadas idênticas o drain variou até ~10% na bateria anterior. A estabilização do clássico às vezes leva 6 a 8 s num dos groups, sem preferência de cenário (aqui, o `kafka-default` com 10 e 50 threads uniforme e o `by-type-status` com 50 threads enviesada). A distribuição do sticky depende da taxa: a pré-carga foi a 2.000 eventos/s, e não aos 100 eventos/s da rodada contínua.

## Quando o round-robin não serve

O round-robin ganhou aqui porque os eventos são independentes: qualquer thread pode processar qualquer evento, em qualquer ordem. Quando a ordem importa, ele não serve.

- **O Kafka só garante ordem dentro de uma partição.** Duas mensagens na mesma partição são lidas na ordem em que foram gravadas. Em partições diferentes, não há ordem nenhuma entre elas.
- **Sem chave, os eventos de uma mesma entidade se espalham.** No `round-robin`, no `kafka-default` e no `kafka-default-small-batch`, os eventos de uma mesma ordem de serviço (`OPEN`, depois `PROCESSING`, depois `DONE`) caem em partições diferentes e são processados por threads diferentes, ao mesmo tempo. O `DONE` pode terminar antes do `OPEN`. Lotes menores não mudam isso: só encurtam as rajadas.
- **Quando a ordem por entidade importa, a chave é o id da entidade.** Com uma chave de alta cardinalidade, todos os eventos de uma ordem vão para a mesma partição, na ordem, e as milhares de ordens diferentes se espalham pelas 100 partições. É o cenário `balanced` da [bateria anterior](#bateria-anterior-drain-com-pré-carga-balanced-x-by-type-status), que ocupou 100 de 100 partições e escalou com as threads. A fila de uma partição passa a ser a soma das ordens que caem nela, e não uma rajada do producer.
- **Uma chave de baixa cardinalidade, como `tipo:status`, não resolve.** Ela dá ordem por categoria, que raramente é o que se quer: a mesma ordem muda de chave quando muda de status. E ela limita o paralelismo ao número de chaves, como mostra o `by-type-status`.

Em resumo: round-robin para eventos independentes, em que só a latência importa; chave com o id da entidade quando a ordem por entidade é requisito.

## Stack

- Java 25, Spring Boot 4.1, Spring Kafka 4.1
- Gradle 9 com Kotlin DSL e um convention plugin em `buildSrc` (toolchain, repositórios e suítes de teste)
- Apache Kafka 4.1 em modo KRaft (1 broker), protocolo de consumer group clássico ou KIP-848
- Micrometer (timer com histograma), HdrHistogram (percentis do status), Prometheus e Grafana, com dashboard provisionado
- JUnit 6, Mockito, AssertJ, Testcontainers (Kafka)

## Estrutura

```text
kafka-partitioning-lab/
├── buildSrc/         # convention plugin do Gradle: toolchain, repositórios e suítes de teste
├── event-contract/   # contrato (pacote serviceorder.api): ServiceOrderEvent, tópicos e a estratégia de cada cenário
│                     #   src/test-commons: ServiceOrderEventProvider, compartilhado pelos testes dos outros módulos
├── load-producer/    # CLI (componente load): recria os tópicos e publica a carga contínua em todos, por taxa e duração
├── consumer/         # componentes serviceorder (um @KafkaListener por cenário, que sobe parado; processors, métricas, latência)
│                     #   e experiment (POST /experiment/start, status, monitor de lag); um usa o outro só pelo api/
├── observability/    # Prometheus e Grafana
├── scripts/          # run-scenario.sh (uma rodada de ponta a ponta), Comparativo.java (tabela e GIF) e os testes deles
├── specs/            # specs e tasks de cada mudança (Spec-Driven Development, ver AGENTS.md)
├── docs/             # resultados de cada rodada, CSV consolidado, evidências de log, linha do tempo
└── compose.yaml      # Kafka, Prometheus, Grafana
```

No consumer, `POST /experiment/start` liga os listeners e marca o instante zero. Um monitor lê os offsets pelo AdminClient a cada 500 ms e guarda o lag de cada cenário e o maior lag que uma única partição chegou a ter. A latência de cada mensagem vai para um timer com histograma (Prometheus) e para um HdrHistogram por cenário, que dá os percentis do status.

## Como rodar

Pré-requisitos: Docker. O JDK 25 é baixado pelo Gradle (toolchain) se não estiver instalado.

Uma rodada inteira com o script, que grava o resultado em `docs/results/` e os logs em `docs/logs/`:

```bash
docker compose up -d
RATE=100 DURATION=10m scripts/run-scenario.sh 100 uniform     # a rodada do resultado acima (~35 min no total)
java scripts/Comparativo.java docs/results/continuo-quatro-bracos/100-uniform   # comparativo.md e comparativo.gif

MODE=drain scripts/run-scenario.sh 10 uniform              # drain com pré-carga, protocolo clássico (~3 min)
MODE=drain scripts/run-scenario.sh 10 uniform 20           # o mesmo, com uma segunda instância ligada em t+20 s
```

O script gera os jars, espera os groups ficarem vazios, recria os tópicos, sobe o consumer e faz o start com `group=all`. Depois ele espera as 400 partições terem dono e ficarem estáveis por 10 s, roda o producer e espera o lag de todos os cenários zerar, até `DURATION` + 30 min. A lista de cenários fica no `scripts/scenario-functions.sh`. Por fim, coleta os resultados e encerra o consumer de forma graciosa.

Com `MODE=drain`, o script recria os tópicos e publica a pré-carga com o consumer parado, sobe o consumer, faz o start com `group=all` e espera todos os cenários chegarem a `DRAINED`, até 30 min. O terceiro argumento, opcional, liga uma segunda instância do consumer na porta 8081 tantos segundos depois do start, para medir o rebalance; as duas são encerradas de forma graciosa. O drain grava só `producer.txt`, `status.json` e `threads.txt`, este com as threads das duas instâncias. Para o KIP-848 com o heartbeat padrão do Kafka, recrie o broker com `KIP848_HEARTBEAT_MS=5000 docker compose up -d kafka` e volte com `docker compose up -d kafka`.

Variáveis do script:
- `RATE` (padrão 100): eventos por segundo em cada tópico.
- `DURATION` (padrão `10m`): tempo de produção, com número e uma unidade (`30s`, `10m`, `1h`).
- `MODE` (padrão `continuo`): `continuo` ou `drain`.
- `EVENTS` (padrão 100000) e `PRELOAD_RATE` (padrão 2000), só no drain: eventos por tópico e taxa da pré-carga; `EVENTS` precisa ser múltiplo de `PRELOAD_RATE`.
- `PROCESSING_COST` (padrão `500ms` no contínuo e `5ms` no drain).
- `GROUP_PROTOCOL` (`classic` ou `consumer`) e `BATTERY` (nome da pasta; padrão `continuo-quatro-bracos` no contínuo, com o sufixo do protocolo fora do clássico, e `drain-quatro-bracos-<protocolo>` no drain).
- Argumentos: `<threads>` (a rodada contínua usa 100), `<uniform|skewed>` e, só no drain, os segundos até ligar a segunda instância. No contínuo, o terceiro argumento é recusado.

Arquivos de cada rodada, em `docs/results/<bateria>/<threads>-<distribuição>/`:
- `producer.txt`: membros nos groups antes da rodada, tempo até a atribuição estabilizar, ocupação de partições de cada tópico, o instante do fim da produção e, se houver, `TIMEOUT`.
- `lag.csv`: a cada 5 s, `segundos,braco,totalLag,maxPartitionLag`, contando do início da produção.
- `tailSeconds.txt`: `cenário segundos` entre o fim da produção e o lag zerar. Um cenário que não zerou no limite fica de fora.
- `status.json`: resposta do `GET /experiment/status` ao fim da rodada.
- `threads.txt`: mensagens processadas por thread de consumer, no formato `instância thread total`.
- `comparativo.md` e `comparativo.gif`: gerados pelo `Comparativo.java`. No comparativo, um cenário sem eventos aparece com "—" nos percentis, e um cenário que estourou o limite aparece com "> limite".

Também dá para rodar as partes à mão:

```bash
# 1. Consumer (os listeners sobem parados)
CONCURRENCY=100 PROCESSING_COST=500ms ./gradlew :consumer:bootRun

# 2. Liga todos os cenários e acompanha
curl -X POST "localhost:8080/experiment/start?group=all"
curl -s localhost:8080/experiment/status

# 3. Carga contínua (recria os tópicos antes; use --reset-topics=false com o consumer já ligado)
./gradlew :load-producer:bootRun --args="--rate=100 --duration=10m --reset-topics=false"
```

O `group` aceita `round-robin`, `by-type-status`, `kafka-default`, `kafka-default-small-batch` ou `all` (padrão). Com outro valor, a resposta é `400` com corpo `application/problem+json` (RFC 9457), cujo `detail` lista os valores aceitos, e nenhum listener é ligado.

O `/experiment/status` traz, por cenário: `group`, `topic`, `groupProtocol`, `state`, `startedAt`, `drainSeconds`, `assignmentSettledSeconds`, `stableDrainSeconds`, `totalLag`, `totalEvents`, `emptyPartitions`, `maxPartitionLag` e `processed`, e os campos desta bateria:
- `latencyP50Ms`, `latencyP95Ms`, `latencyP99Ms` e `latencyMaxMs`: do timestamp do registro no Kafka ao fim do processamento, em todas as mensagens desde o start do cenário, com erro relativo de até 1%. Ficam `null` antes da primeira mensagem processada.
- `maxPartitionLagPeak`: o maior `maxPartitionLag` visto desde o start, ou seja, a maior fila que uma única partição chegou a ter.

Com produção contínua, o lag pode zerar no meio da rodada, e então o `state` vira `DRAINED` e o `drainSeconds` é preenchido cedo. Nesta bateria, quem marca o fim da rodada é o script, e não esses campos.

Acompanhe pelo dashboard em http://localhost:3000/d/partitioning-experiment: lag total e por partição, throughput por cenário e por thread, mensagens processadas por partição e P50/P95/P99 de latência por cenário.

Parâmetros do producer: `--rate` (padrão 100, eventos por segundo em cada tópico), `--duration` (padrão `10m`; `0s` só recria os tópicos), `--distribution=uniform|skewed`, `--target=all|round-robin|by-type-status|kafka-default|kafka-default-small-batch` (padrão `all`), `--reset-topics` (padrão `true`) e `--seed` (padrão 42). A distribuição `skewed` sorteia 60% `OPEN`, 20% `PROCESSING` e 5% para cada um dos outros status. O tipo é sempre uniforme. No fim, o log traz por tópico os eventos publicados, a ocupação das partições e o maior atraso do envio em relação ao agendado.

Parâmetros do consumer:
- `CONCURRENCY` (padrão 10; o script passa o primeiro argumento).
- `PROCESSING_COST` (padrão `5ms` na aplicação; o script passa `500ms` no contínuo e `5ms` no drain).
- `GROUP_PROTOCOL`: `classic` (padrão, `CooperativeStickyAssignor`) ou `consumer`, o protocolo do KIP-848.
- `KAFKA_BOOTSTRAP_SERVERS` (padrão `localhost:9092`).
- `SHUTDOWN_ENDPOINT=unrestricted`: libera o `POST /actuator/shutdown`.

O Kafka do compose sobe com heartbeat de 1 s para o protocolo do KIP-848 (o padrão do Kafka é 5 s). `KIP848_HEARTBEAT_MS=5000 docker compose up -d kafka` volta ao padrão. O protocolo clássico não é afetado.

**Encerre o consumer de forma graciosa entre rodadas.** Use Ctrl+C ou o `/actuator/shutdown`, nunca kill forçado. Um processo morto à força não tira os consumers do group, e eles ficam como membros "fantasmas" até o `session.timeout` (45 s), segurando partições. O script já faz isso e confere que os groups estão vazios antes de cada rodada:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --group partitioning-lab.round-robin --members
```

## Testes

```bash
./gradlew check           # todas as suítes de todos os módulos
./gradlew test            # só os unitários (src/test): sem Spring nem Docker
./gradlew testIntegration # integração (src/test-integration): endpoints com @WebMvcTest, sem Kafka nem Docker
./gradlew testComponent   # componente (src/test-component): os quatro cenários ponta a ponta com Kafka no Testcontainers, nos dois protocolos

bash scripts/scenario-functions-test.sh   # funções do run-scenario.sh
bash scripts/comparativo-test.sh          # Comparativo.java sobre a pasta de exemplo em scripts/testdata
```

Os testes de componente precisam de Docker. Sem Docker eles são pulados, e o `check` passa sem tê-los executado. Os dois testes em bash ficam fora do `check`. No Windows, use `gradlew.bat` e rode os testes em bash pelo Git Bash.

## Bateria anterior: drain com pré-carga (`balanced` x `by-type-status`)

Antes da produção contínua, o experimento comparava dois cenários num drain: o producer publicava 100 mil eventos com o consumer parado, e o start media quanto tempo cada group levava para zerar o lag. O cenário `balanced` usava o id da ordem como chave (alta cardinalidade, 100 de 100 partições). Ele saiu do experimento, e os comandos desta bateria (`--events` e `group=both`) não existem mais; o modo drain atual do script ([drain com pré-carga](#resultado-drain-com-pré-carga)) refaz os mesmos cenários com os quatro cenários. Os resultados e as evidências continuam em `docs/results/` e `docs/evidence/`, e o texto abaixo é o registro dessa bateria.

O handler pagava 5 ms por mensagem (`PROCESSING_COST=5ms`), com `max.poll.records=100` e ack `BATCH` nos dois cenários.

### Cenários

Cada configuração rodou uma vez, na mesma máquina, com os dois cenários ao mesmo tempo na mesma JVM, 100 mil eventos e 5 ms por mensagem. Entre duas rodadas idênticas, o drain variou até ~10% (99,7 s e 88,4 s no `by-type-status`, protocolo clássico, 10 threads, uniforme). Os números servem para comparar cenários e protocolos, não como benchmark absoluto.

A coluna "estabilização" vai do start até a última mudança de atribuição de partições nesta instância. Ela é registrada por um rebalance listener e aparece em `assignmentSettledSeconds` no `/experiment/status`.

**1. Drain com pré-carga, protocolo clássico** (`CooperativeStickyAssignor`):

| Threads | Distribuição | Drain `balanced` (s) | Drain `by-type-status` (s) | Estabilização `balanced` / `by-type-status` (s) | Thread mais carregada `balanced` / `by-type-status` | Threads ociosas `by-type-status` |
|---|---|---|---|---|---|---|
| 10 | uniform | 53,7 | 88,4 | 0,4 / 6,6 | 10.082 / 16.794 | 0 de 10 |
| 10 | skewed | 53,3 | 100,2 | 0,3 / 0,2 | 10.082 / 19.038 | 0 de 10 |
| 50 | uniform | 12,3 | 43,6 | 0,8 / 8,5 | 2.113 / 6.756 | 22 de 50 |
| 50 | skewed | 12,3 | 70,0 | 0,8 / 1,0 | 2.113 / 13.177 | 25 de 50 |

A conta de piso (custo × mensagens da thread mais carregada) explica os números:

- `balanced`: cada thread recebe 100/N partições com cerca de 1.000 mensagens. O piso é de ~50 s com 10 threads e ~10,6 s com 50, e o drain medido fica 5 a 15% acima.
- `by-type-status` uniforme: cada chave tem cerca de 3.300 mensagens, e a partição com duas chaves tem 6.731. Como uma partição é atendida por uma thread só, **o piso é de ~34 s com qualquer número de threads.**
- `by-type-status` enviesado: a chave `tipo:OPEN` mais cheia tem 12.133 mensagens. **O piso é de ~61 s com qualquer número de threads.**

Com 10 threads, o `by-type-status` fica acima desse piso porque algumas threads somam várias partições quentes: a mais carregada recebeu 16.794 mensagens, contra ~10 mil por thread no `balanced`. Com 50 threads, o `balanced` cai de 53 s para 12 s. O `by-type-status` cai só até a partição mais cheia, e metade das threads não recebe nenhuma mensagem.

**2. Drain com pré-carga, protocolo do KIP-848** (`GROUP_PROTOCOL=consumer`, assignor `uniform` do broker). Rodei duas vezes: com o heartbeat padrão do broker (5 s) e com 1 s. O `compose.yaml` sobe com 1 s; para reproduzir o padrão, use `KIP848_HEARTBEAT_MS=5000 docker compose up -d kafka`.

| Threads | Distribuição | Drain `balanced` (s), heartbeat 5 s → 1 s | Drain `by-type-status` (s), heartbeat 5 s → 1 s | Estabilização (s), heartbeat 5 s → 1 s | Thread mais carregada `by-type-status` (5 s / 1 s) | Threads ociosas `by-type-status` (1 s) |
|---|---|---|---|---|---|---|
| 10 | uniform | 68,8 → 58,2 | 118,8 → 92,9 | 10,3 → 3,8 | 19.805 / 16.730 | 0 de 10 |
| 10 | skewed | 68,8 → 58,8 | 155,6 → 137,0 | 10,4 → 3,7 | 26.906 / 25.127 | 0 de 10 |
| 50 | uniform | 27,1 → 16,0 | 69,4 → 57,8 | 11,4 → 5,2 | 10.101 / 10.101 | 27 de 50 |
| 50 | skewed | 26,9 → 16,4 | 100,7 → 89,0 | 11,2 → 6,8 | 16.017 / 15.947 | 25 de 50 |

No protocolo novo, a primeira consumer a entrar recebe as 100 partições, e o broker redistribui aos poucos. A atribuição chega ao cliente na resposta do heartbeat, e mover uma partição custa pelo menos dois ciclos: revogar no dono antigo e atribuir ao novo. Com o padrão de 5 s (`group.consumer.heartbeat.interval.ms` e `group.consumer.min.heartbeat.interval.ms`), o group levou sempre ~10–11 s para estabilizar. Com 1 s, levou de 3,7 a 6,8 s. Cada segundo de estabilização aparece no drain do `balanced`: com 50 threads, ele caiu de 27,1 s para 16,0 s, mas continua acima dos 12,3 s do clássico, que estabiliza em menos de 1 s.

O `by-type-status` ficou pior que no clássico nas duas configurações, porque o assignor do broker também não conhece a carga das partições. O padrão se repetiu nas duas baterias: com 50 threads e distribuição uniforme, a thread mais carregada recebeu 10.101 mensagens nas duas. Com estas 29 partições ocupadas, o assignor `uniform` junta partições quentes na mesma thread com mais frequência que o `CooperativeStickyAssignor`: 25.127 mensagens na thread mais carregada com 10 threads e distribuição enviesada, contra 19.038 no clássico.

**3. Rebalance no meio do drain.** Durante a rodada, suba uma segunda instância e ligue os listeners nela:

```bash
SERVER_PORT=8081 CONCURRENCY=10 ./gradlew :consumer:bootRun
curl -X POST "localhost:8081/experiment/start?group=both"
```

O Prometheus já raspa a porta 8081. O tempo de drain vale o medido pela instância 8080, que marcou o instante zero. Resultado com 10 threads, distribuição uniforme e a segunda instância (mais 10 threads) ligada em t+26–27 s:

| Protocolo | Cenário | Sem a 2ª instância (s) | Com a 2ª instância (s) | Mensagens 8080 / 8081 |
|---|---|---|---|---|
| clássico | `balanced` | 53,7 | 55,2 | 54.000 / 46.000 |
| clássico | `by-type-status` | 88,4 | 71,2 | 60.632 / 39.368 |
| KIP-848, heartbeat 5 s | `balanced` | 68,8 | 63,5 | 69.474 / 30.526 |
| KIP-848, heartbeat 5 s | `by-type-status` | 118,8 | 94,7 | 68.643 / 31.357 |
| KIP-848, heartbeat 1 s | `balanced` | 58,2 | 54,5 | 66.820 / 33.180 |
| KIP-848, heartbeat 1 s | `by-type-status` | 92,9 | 79,0 | 69.043 / 30.957 |

No clássico, o `balanced` **não ganhou nada**. Pelo Prometheus, a instância 8080 parou de processar logo depois do rebalance, com exatamente 54.000 mensagens, e a 8081 fez sozinha as 46.000 restantes. O motivo está no log. O `CooperativeStickyAssignor` deixou cada consumer da 8080 com metade das partições que já tinha (por exemplo, a consumer 1 ficou com 0, 10, 20, 30 e 40) e entregou a outra metade para a instância nova. Só que o assignor não olha o lag: a consumer drena as partições mais ou menos uma de cada vez, e as que ficaram com ela já estavam vazias. Todo o backlog foi para a instância nova, e a capacidade total não mudou. O `by-type-status` ganhou porque as partições quentes se espalharam por 20 threads (a thread mais carregada caiu de 16.794 para 10.151 mensagens).

No KIP-848, a segunda instância recebeu menos trabalho (~30% das mensagens), e os dois cenários ganharam um pouco nas duas configurações de heartbeat. Mesmo assim, com 20 threads o `balanced` só chegou ao tempo do clássico com 10 (54,5 s contra 53,7 s).

### Validação no lab

As baterias acima foram medidas quando o experimento ainda vivia no order-service, com Postgres, JPA e o cliente do ViaCEP na mesma JVM. Depois da extração, a bateria clássica foi repetida neste projeto com o mesmo script (`docs/results/lab-validation-classic/`):

| Cenário | order-service: drain `balanced` / `by-type-status` (s) | lab: drain `balanced` / `by-type-status` (s) | Thread mais carregada `by-type-status` (order-service / lab) |
|---|---|---|---|
| 10 threads, uniform | 53,7 / 88,4 | 53,3 / 88,0 | 16.794 / 16.774 |
| 10 threads, skewed | 53,3 / 100,2 | 53,0 / 99,4 | 19.038 / 19.038 |
| 50 threads, uniform | 12,3 / 43,6 | 18,7 / 36,3 | 6.756 / 6.766 |
| 50 threads, skewed | 12,3 / 70,0 | 12,0 / 69,7 | 13.177 / 13.177 |
| 10 threads, uniform, rebalance | 55,2 / 71,2 | 54,5 / 71,0 | 10.151 / 10.151 |

A carga por thread é praticamente a mesma, e os drains ficam a menos de 1 s de diferença, com uma exceção: 50 threads, uniforme. Lá, o tempo de estabilização do group trocou de cenário. No order-service, o `by-type-status` levou 8,5 s para estabilizar e o `balanced` 0,8 s. No lab foi o contrário: 7,2 s no `balanced` e 0,9 s no `by-type-status`. Descontada a estabilização, os dois drains continuam no mesmo patamar. No protocolo clássico, de vez em quando um dos groups leva 6 a 8 s para estabilizar, sem preferência por cenário; vale lembrar disso ao comparar rodadas isoladas.

O rebalance repetiu o padrão: a instância 8080 parou em 49.940 mensagens logo depois que a segunda instância entrou (t+24 s), e o drain do `balanced` não melhorou.

### Conclusão

1. **Chave de baixa cardinalidade desperdiça partições, e o desperdício não se resolve com threads.** Tipo+status gera 30 chaves, que ocupam 29 das 100 partições. Com 50 threads, metade fica sem nenhuma mensagem. No protocolo clássico, o drain do `by-type-status` foi 1,6 a 1,9 vez o do `balanced` com 10 threads, e 3,5 a 5,7 vezes com 50 threads (43,6 s e 70,0 s contra 12,3 s).
2. **O piso é a partição mais cheia.** Uma partição é atendida por uma thread só. Com 5 ms por mensagem, a partição com duas chaves (6.731 mensagens) segura o drain uniforme em ~34 s, e a chave `tipo:OPEN` mais cheia (12.133 mensagens) segura o enviesado em ~61 s, com qualquer número de threads. Com distribuição real, que é enviesada, a chave de baixa cardinalidade vira hot partition.
3. **Com chave de alta cardinalidade, o paralelismo escala.** O `balanced` caiu de 53 s para 12 s ao passar de 10 para 50 threads, perto do piso teórico.
4. **Nenhum assignor olha lag ou carga.** No rebalance clássico, o assignor manteve as partições já drenadas na instância antiga e passou o backlog inteiro para a nova: o cenário balanceado não acelerou. O assignor do broker, no KIP-848, também distribui partições sem saber quais são quentes.
5. **O KIP-848 foi mais lento que o clássico neste experimento, e o heartbeat do broker é a alavanca.** No protocolo novo, a atribuição avança a cada heartbeat. Com o padrão de 5 s, o group levou ~10 s para se formar. Com 1 s, levou ~4–7 s, e o drain do `balanced` com 50 threads caiu de 27,1 s para 16,0 s. Ainda ficou atrás dos 12,3 s do clássico, que estabiliza em menos de 1 s. Os ganhos do protocolo novo (rebalance sem barreira global, menos impacto em groups grandes que mudam com frequência) não aparecem num group pequeno que se forma uma vez para um drain curto. Heartbeat menor também significa mais requisições ao coordenador do group, então reduzi-lo é uma escolha de custo, não um padrão a copiar sem pensar.
6. **Na prática:** use uma chave de alta cardinalidade (como o id da entidade) quando só precisa de ordem por entidade, que é o caso das ordens de serviço. Uma chave por categoria (tipo, status) só se justifica se a ordem por categoria for requisito, e ela fixa um teto de paralelismo igual ao número de categorias. A chave tipo+status também não garante ordem por ordem de serviço, porque a mesma ordem muda de chave quando muda de status.

**Erro de método corrigido:** a primeira versão destes resultados encerrava a aplicação com kill forçado entre rodadas. Os consumers "fantasmas" seguravam o group até o session timeout, e as rodadas de 50 threads mediram 23 a 28 s de "formação do group", que levaram a uma conclusão errada sobre o custo de muitos consumers. Todos os números acima foram refeitos com encerramento gracioso e com os groups conferidos vazios antes de cada rodada.
