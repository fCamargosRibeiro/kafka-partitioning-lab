# Spec: padronização do código conforme o CODING_STANDARDS

Status: **concluída** (2026-12-12; aprovada em 2026-12-12)

## Objetivo

Deixar o código, o build e os testes do `kafka-partitioning-lab` de acordo com o `CODING_STANDARDS.md`, **sem mudar nenhum comportamento observável do experimento**. A mudança é só estrutural: os números medidos continuam reproduzíveis.

## Invariantes (o que não pode mudar)

- Nomes dos tópicos (`service-orders.balanced`, `service-orders.by-type-status`), número de partições (100) e fator de replicação.
- Estratégias de chave: id da ordem no braço `balanced`, e `tipo:status` no braço `by-type-status`.
- Ids dos listeners (`balanced`, `by-type-status`), consumer groups (`partitioning-lab.<braço>`), `autoStartup=false`, `concurrency`, ack e configuração do consumer.
- Nomes, tags e descrições das métricas: `experiment.events.processed`, `experiment.event.latency`, `experiment.partition.lag`, `experiment.lag.total`, `experiment.partitions.empty` e `experiment.drain.seconds`.
- Endpoints `POST /experiment/start?group=...` e `GET /experiment/status`, incluindo o formato do JSON, os nomes dos campos e os campos nulos enquanto o braço não terminou.
- Propriedades e variáveis de ambiente: `CONCURRENCY`, `PROCESSING_COST`, `GROUP_PROTOCOL`, `KAFKA_BOOTSTRAP_SERVERS`, `SHUTDOWN_ENDPOINT`, `experiment.*` e `load.*`.
- Argumentos do producer (`--events`, `--distribution`, `--target`, `--reset-topics`, `--seed`) e a sequência de eventos gerada para uma mesma semente.
- Mensagens de log usadas pelo `scripts/run-scenario.sh`.
- Arquivos `compose.yaml`, `observability/` e `scripts/`.

## Regras

### Build

- R1. Os builds passam para Kotlin DSL: `settings.gradle.kts`, `build.gradle.kts` na raiz e em cada módulo.
- R2. Um convention plugin em `buildSrc` (`partitioninglab.java-conventions`) concentra a toolchain Java 25, os repositórios, o JUnit Platform e as suítes de teste (source sets e tasks `Test`). Cada módulo declara só as próprias dependências.
- R3. A task `check` depende de todas as suítes de teste existentes no módulo.
- R4. Não há version catalog nem dependências novas, exceto o plugin `java-test-fixtures` do próprio Gradle. As versões das dependências de teste, JUnit incluído, vêm só do BOM do Spring Boot.

### Estrutura e componentes

- R5. Os 3 módulos Gradle continuam existindo, e a estrutura `src/main`, `src/test`, `src/test-integration`, `src/test-component` e `src/test-commons` vale dentro de cada módulo. Uma pasta de suíte só é criada se tiver teste.
- R6. `event-contract`: um único pacote, `com.partitioninglab.serviceorder.api`, com `ServiceOrderEvent`, `ServiceOrderType`, `StatusType`, `ExperimentTopic` e `Topics`, todos públicos. O módulo inteiro é o contrato.
- R7. `consumer`, componente `serviceorder` (consumo e processamento):
  - `ServiceOrderConsumer`, que hoje é `ServiceOrderEventListener`;
  - `ServiceOrderService`, que hoje é `ServiceOrderEventHandler`, com o custo simulado e o despacho por status;
  - os processors `OpenProcessor`, `ClosedProcessor`, `WaitingApprovalProcessor` e a interface `ServiceOrderProcessor`;
  - as métricas de processamento e a configuração do protocolo do consumer group;
  - `api/ServiceOrderComponent`, que expõe a contagem de eventos processados por braço, o `groupId` do braço e o protocolo do consumer group, implementada por `ServiceOrderComponentImpl`;
  - tudo fora de `api/` é package-private.
- R8. `consumer`, componente `experiment` (ligar os braços e medir o drain):
  - `ExperimentController`, `ExperimentService`, `DrainMonitor` e `AssignmentTracker`, junto com a configuração dos tópicos e do rebalance listener;
  - `api/ArmStatusResponse`, que hoje é `ArmStatus`;
  - tudo fora de `api/` é package-private;
  - o componente usa o `serviceorder` só por `ServiceOrderComponent`;
  - não se cria `ExperimentComponent`, porque nenhum consumidor está fora do componente.
- R9. `load-producer`: um componente `load` com `LoadRunner`, `EventGenerator`, `Distribution`, `PartitionHistogram`, `TopicResetter` e `LoadProperties`, todos package-private. Só as classes `*Application` continuam públicas, e ficam no pacote raiz do módulo.

### Código

- R10. O `AdminClient` do consumer passa a ser um bean injetado pelo construtor. O fechamento com timeout de 2 s vai para a definição do bean.
- R11. A classe interna `Arm` e o `@Scheduled` do `ExperimentService` saem para `DrainMonitor`. O cálculo de lag, de partições vazias, do drain, da estabilização e do `stableDrain` é movido sem alteração.
- R12. Nenhum método retorna `null`. Buscas que podem não encontrar retornam `Optional`, como `settledSeconds` e `AssignmentTracker.lastChange`. A exceção são os campos nulos de `ArmStatusResponse`, que fazem parte do contrato JSON.
- R13. Nenhuma classe de produção tem mais de 5 dependências no construtor.

### Testes

- R14. Os testes de Testcontainers (`PartitioningExperimentIntegrationTest` e a variante KIP-848) vão para `consumer/src/test-component/`, no pacote `serviceorder`, e controlam o experimento pelos endpoints públicos (`MockMvc`). As asserções continuam as mesmas.
- R15. `ServiceOrderEventProvider` fica em `event-contract/src/test-commons/` e é publicado pelo `java-test-fixtures`. Os testes que montam `ServiceOrderEvent` passam a usá-lo.
- R16. Os métodos de teste seguem `dado[Contexto]_quando[Metodo]_deve[Resultado]`, e o corpo é dividido em Given / When / Then.
- R17. Os testes não usam `ArgumentCaptor`, `lenient()`, stubs sem uso, estado compartilhado nem `@Autowired` em campo. A injeção é por construtor, com `@TestConstructor(autowireMode = ALL)`.
- R18. A verificação do processor de OPEN continua garantindo duas coisas: a quantidade exata de chamadas (`openEvents × 2`) e que todas recebem um evento OPEN. Para isso usa `verify(..., times(n))` com `argThat` e com `any()`.
- R19. O `System.out.printf` do `PartitionOccupancyTest` é removido.
- R20. Antes de mover qualquer código do `consumer`, ganham testes unitários de caracterização: o cálculo do monitor (lag, partições vazias, drain, estabilização e `stableDrain`), o `groupProtocolConfigs()` e o despacho do `ServiceOrderService`. Esses testes passam no código atual e continuam passando depois.

### Documentação

- R21. As seções Stack, Estrutura e Como rodar do README são atualizadas com os pacotes, o `.kts` e as suítes de teste.
- R22. O `CODING_STANDARDS.md` ganha uma seção de exceções do projeto, com três itens: a estrutura vale por módulo, o módulo de contrato é um `api/`, e os campos nulos de `ArmStatusResponse` são permitidos.

## Critérios de aceitação

- CA1. `gradlew.bat check`, com Docker rodando, passa no início e no fim. O relatório mostra os testes de componente **executados**, nenhum pulado. (R3, R14)
- CA2. Não existe nenhum arquivo `build.gradle` ou `settings.gradle` em Groovy, e toolchain, repositórios e suítes aparecem uma única vez, no convention plugin. (R1, R2)
- CA3. Cada módulo e componente tem os pacotes e as classes listados em R6–R9. Nenhuma classe fora de `api/` (ou de `*Application`) é `public`, e o código compila assim. (R6–R9)
- CA4. Nenhuma classe do `experiment` importa algo do `serviceorder` além de `serviceorder.api`. (R8)
- CA5. O `AdminClient` só é criado na definição do bean, no `KafkaExperimentConfig`, e nenhuma classe que o usa o cria. Não há `return null` no código de produção. (R10, R12)
- CA6. O cálculo do monitor dá os mesmos resultados antes e depois: os testes de caracterização de R20 passam nos dois momentos. (R11, R20)
- CA7. Todos os métodos de teste seguem o padrão de nome. Não há `ArgumentCaptor`, `lenient()`, `@Autowired` em campo nem `System.out` nos testes. (R16, R17, R19)
- CA8. `ServiceOrderEventProvider` existe em `event-contract/src/test-commons/` e é usado pelos testes do `load-producer` e do `consumer`. (R15)
- CA9. Os invariantes acima estão preservados: os testes de componente cobrem os tópicos, as chaves, o drain e o despacho, e uma revisão do diff confirma que nomes de métricas, endpoints, propriedades e logs não mudaram.
- CA10. O README e o `CODING_STANDARDS.md` refletem a nova estrutura e as exceções. (R21, R22)

## Casos de erro

- Sem Docker, o `check` passa porque os testes de componente são pulados. Esse resultado **não** conta para o CA1.
- Se uma regra exigir mudar um invariante, a implementação para e o desvio é apontado. A spec não é editada para acomodar o código.
- Se algum teste de caracterização falhar no código atual, o teste está errado e é corrigido antes de qualquer refatoração.

## Fora de escopo

- Bugs que já existiam, achados pelo `/code-review` na T8 (Q24). Corrigidos em [`specs/pendencias-padronizacao/`](../pendencias-padronizacao/spec.md) (P1 e P2), com teste de regressão:
  - `DrainMonitor.monitor()` captura `Exception` e perde a interrupção da thread, o que pode atrasar o shutdown em até 15 s;
  - `POST /experiment/start` com um `group` desconhecido responde HTTP 500 em vez de 400.
- `TopicResetter`, do `load-producer`, cria o próprio `AdminClient` (`AdminClient.create` num try-with-resources), o que vai contra a regra de inversão de dependência. A R10 só tratou o `consumer`. Achado na verificação da T9 e corrigido em [`specs/pendencias-padronizacao/`](../pendencias-padronizacao/spec.md) (P3).
- Traduzir comentários e Javadoc. Eles continuam em português.
- Uniformizar construtores explícitos e `@RequiredArgsConstructor`.
- Transformar `state` (`IDLE`, `RUNNING`, `DRAINED`) em enum.
- Testes novos para código que não muda de lugar.
- Version catalog, novas dependências e mudanças em `compose.yaml`, `observability/` ou `scripts/`.

## Entrega

- Branch `padronizacao-codigo`, com um commit por fatia do `tasks.md`, cada um com autorização explícita. Sem push e sem merge.

## Histórico de mudanças

- 2026-12-12, durante a T2, aprovado pelo usuário (Q20): R2 e R4 trocam o `jvm-test-suite` por source sets e tasks `Test`. As suítes customizadas do `jvm-test-suite` injetam `junit-jupiter:5.12.2`, que vence o JUnit 6.0.3 do BOM do Spring Boot, e a `JvmTestSuite` do Gradle 9.2.1 não permite usar o JUnit Platform sem fixar uma versão.
- 2026-12-12, durante a T6, aprovado pelo usuário (Q21): o `ServiceOrderComponent` passa a expor também o protocolo do consumer group (`groupProtocol()`). O `ArmStatusResponse` devolve esse valor, e as properties do consumo ficam package-private no `serviceorder`.
- 2026-12-12, durante a T6, aprovado pelo usuário (Q22): o teste de componente vai para o pacote `serviceorder` e controla o experimento por `POST /experiment/start` e `GET /experiment/status` via `MockMvc`. Ele precisa enxergar o `OpenProcessor`, que é package-private no `serviceorder`, e o `ExperimentService` vai ficar package-private no `experiment` na T7.
- 2026-12-12, durante a T7, aprovado pelo usuário (Q23): o CA5 deixa de exigir "nenhum `AdminClient.create` em produção". O bean precisa ser criado em algum lugar, então o critério passa a ser que ele só é criado na definição do bean e chega por construtor a quem o usa, como pede a R10.
- 2026-12-12, depois da T9, aprovado pelo usuário (Q25 e Q26). O commit `15978ff` levou por engano uma remoção de `docs/` que já estava no stage antes da sessão. A pasta foi restaurada idêntica à da `main`, e a pendência "recuperar `docs/`" deixou de existir. Na mesma rodada, o fechamento do `AdminClient` voltou para o `@PreDestroy` de quem o usa, agora o `DrainMonitor`, para o cliente não ser fechado antes do monitor no shutdown.
