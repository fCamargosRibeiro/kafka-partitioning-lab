# Tasks: padronização do código

Spec: [spec.md](spec.md). Cada task é uma fatia pequena que vira um commit na branch `padronizacao-codigo`, sempre com autorização explícita. Ao fim de toda task, `gradlew.bat check` roda com Docker e passa, e os testes de componente aparecem executados, sem nenhum pulado.

Referência antes de qualquer mudança (2026-12-12): `check --rerun-tasks` passou com 6 testes e 0 pulados. São eles `PartitioningExperimentIntegrationTest`, `PartitioningExperimentKip848IntegrationTest`, `EventGeneratorTest` (2 testes) e `PartitionOccupancyTest` (2 testes).

## T1. Testes de caracterização do consumer

Regras: R20, R16. Critério: CA6.

- [x] `groupProtocolConfigs()`. Com `classic`, retorna o `CooperativeStickyAssignor`. Com `consumer`, retorna só o protocolo. Com qualquer outro valor, lança `IllegalArgumentException`.
- [x] Despacho do handler. O evento OPEN vai para o processor de OPEN. Um status sem processor não chama nenhum processor e mesmo assim registra a métrica. O custo é aplicado também a status sem processor (no lugar de "o custo `0ms` não faz o handler dormir", que não dá para verificar de forma determinística).
- [x] Cálculo do monitor de offsets a partir de offsets de fim, de início e commitados:
  - lag por partição e lag total;
  - partições vazias e total de eventos;
  - estado `IDLE`, `RUNNING` ou `DRAINED`;
  - drain registrado só depois do start, com lag 0 e pelo menos um evento;
  - estabilização ignorada quando é anterior ao start;
  - `stableDrain` limitado a no mínimo 0 e arredondado em 3 casas.
- [x] Os testes ficam em `consumer/src/test/`, sem Spring. Usam Mockito para `AdminClient`, `KafkaListenerEndpointRegistry` e `MeterRegistry` (`SimpleMeterRegistry`).
- [x] Todos passam no código atual, sem nenhuma mudança de produção. Foram 16 testes (`ExperimentPropertiesTest`, `ServiceOrderEventHandlerTest`, `ExperimentServiceTest`). O `Arm` foi coberto pela superfície que já existia (`start`, `status`, `monitor` e gauges), com `mockStatic` no `AdminClient.create`.

Observação: se o cálculo de `Arm` não puder ser testado sem mudar código de produção, a T1 cobre só o que já está acessível hoje. O restante é coberto na T7, primeiro com o teste falhando, antes de mover o código.

## T2. Build em Kotlin DSL com convention plugin e suítes de teste

Regras: R1–R5, R14. Critérios: CA1, CA2.

- [x] Criar `buildSrc/` com `partitioninglab.java-conventions.gradle.kts`. Ele concentra a toolchain 25, o `mavenCentral`, o JUnit Platform e as suítes `testIntegration` e `testComponent` (source sets e tasks `Test`, cada uma com a sua pasta, conforme a Q20), e faz `check` depender delas.
- [x] Converter `settings.gradle`, o `build.gradle` da raiz e os dos 3 módulos para `.kts`. Os classpaths de produção ficaram idênticos ao build Groovy, e os da suíte `testComponent` ficaram idênticos ao antigo classpath de teste do consumer. Os testes unitários do consumer passam a usar só o `spring-boot-starter-test`, que já vinha por transitividade.
- [x] Mover os dois testes de Testcontainers para `consumer/src/test-component/java`, com as asserções intactas.
- [x] Conferir que não sobrou nenhum `.gradle` em Groovy e que `check` executa a suíte `test-component`: 22 testes, 0 pulados.

## T3. Pacote único no event-contract

Regras: R6. Critérios: CA3 e CA9 (parcial).

- [x] Mover `ServiceOrderEvent`, `ExperimentTopic`, `Topics`, `ServiceOrderType` e `StatusType` para `com.partitioninglab.serviceorder.api`.
- [x] Atualizar os imports nos outros módulos. Nenhum nome de tópico, chave ou valor de enum muda. O `spring.json.value.default.type` do consumer passou a apontar para o novo pacote. O producer não grava headers de tipo, então o JSON que trafega não muda.

## T4. ServiceOrderEventProvider no test-commons

Regras: R15. Critério: CA8.

- [x] Aplicar `java-test-fixtures` no `event-contract`, apontando para `src/test-commons/java`.
- [x] Criar o `ServiceOrderEventProvider` com fábricas para os cenários que os testes já usam: `withStatus`, `withTypeAndStatus` e `randomTypeAndStatus(Random)`. A fábrica "com `producedAt`" não foi criada porque nenhum teste usa (YAGNI).
- [x] Fazer o `consumer` e o `load-producer` dependerem de `testFixtures(project(":event-contract"))` em todas as suítes.
- [x] Substituir pelo provider a construção direta de `ServiceOrderEvent` nos testes. Os classpaths de produção e os boot jars não mudam.

## T5. Componente load no load-producer

Regras: R9. Critério: CA3.

- [x] Mover `LoadRunner`, `EventGenerator`, `Distribution`, `PartitionHistogram`, `TopicResetter` e `LoadProperties` para `com.partitioninglab.loadproducer.load`, todos package-private (só o `run()` continua público, porque implementa `CommandLineRunner`).
- [x] `LoadProducerApplication` continua pública no pacote raiz. Smoke test: a aplicação sobe com broker inexistente, encontra os beans e faz o binding dos argumentos. O nome do logger muda para `loadproducer.load.*`, mas o `run-scenario.sh` lê só o texto da mensagem.
- [x] Mover os testes do `load-producer` para o mesmo pacote.

## T6. Componente serviceorder no consumer

Regras: R7. Critérios: CA3 e CA4 (parcial).

- [x] Criar `com.partitioninglab.consumer.serviceorder` com:
  - `ServiceOrderConsumer`, renomeado de `ServiceOrderEventListener`;
  - `ServiceOrderService`, renomeado de `ServiceOrderEventHandler`;
  - os processors e a interface `ServiceOrderProcessor`;
  - as métricas de processamento, que estavam em `ExperimentMetrics` e agora ficam em `ServiceOrderMetrics`;
  - a configuração do protocolo do consumer group (`ServiceOrderProperties`, que era `ExperimentProperties`, e `ServiceOrderKafkaConfig`).
- [x] Criar `serviceorder/api/ServiceOrderComponent` com a contagem de processados por braço, o `groupId` do braço e o `groupProtocol()` (Q21), implementado por `ServiceOrderComponentImpl`.
- [x] Deixar tudo fora de `api/` package-private. O `experiment` passa a usar só `ServiceOrderComponent`, e o `ExperimentService` cai para 5 dependências.
- [x] Os ids dos listeners, os groups e os nomes e tags das métricas ficam iguais.
- [x] Mover o teste de componente para o pacote `serviceorder` e fazê-lo controlar o experimento pelos endpoints via `MockMvc` (Q22). Os testes unitários do consumo vão junto: `ServiceOrderPropertiesTest` e `ServiceOrderServiceTest`.

## T7. Componente experiment: DrainMonitor, bean do AdminClient e Optional

Regras: R8, R10–R13. Critérios: CA3–CA6.

- [x] Criar o bean do `AdminClient` (`drainAdminClient`, no `KafkaExperimentConfig`), sem fechamento automático do Spring, e injetá-lo pelo construtor do `DrainMonitor`, que o fecha em 2 s no `@PreDestroy` (Q26).
- [x] Extrair `Arm` e o `@Scheduled` para `DrainMonitor`, sem mudar o cálculo. Os testes da T1 passam sem alterar nenhuma asserção: muda só a montagem, que passa a injetar o `AdminClient` falso direto, sem `mockStatic`. O `ExperimentService` fica só com o start dos listeners.
- [x] Trocar o retorno nulo por `Optional` em `settledSeconds` e em `AssignmentTracker.lastChange`. Os campos de `ArmStatusResponse` continuam podendo ser nulos.
- [x] Renomear `ArmStatus` para `experiment/api/ArmStatusResponse`. O JSON fica idêntico, porque os nomes dos componentes do record não mudaram.
- [x] Deixar `ExperimentController`, `ExperimentService`, `DrainMonitor`, `AssignmentTracker` e a configuração package-private. Nenhuma classe tem mais de 5 dependências no construtor: são 2 no `ExperimentService` e 4 no `DrainMonitor`.

## T8. Testes conforme o padrão

Regras: R16–R19. Critério: CA7.

- [x] Renomear todos os métodos de teste para `dado…_quando…_deve…` e organizar o corpo em Given / When / Then.
- [x] Trocar o `ArgumentCaptor` por `verify(openProcessor, times(n)).handle(argThat(...OPEN))` mais `verify(openProcessor, times(n)).handle(any())`. Também entra `assertThat(openEvents).isPositive()`, porque o `atLeastOnce()` antigo falharia se não houvesse nenhum evento OPEN.
- [x] Trocar o `@Autowired` em campo por `@TestConstructor(autowireMode = ALL)` com construtor, também na subclasse KIP-848. O `@MockitoSpyBean` continua em campo, porque é override de bean e não injeção.
- [x] Remover o `System.out.printf` do `PartitionOccupancyTest`.
- [x] Confirmar com grep que não há `ArgumentCaptor`, `lenient(`, `@Autowired` em campo nem `System.out` nos testes.
- [x] Separar `DrainMonitorTest` (os 8 casos do monitor, com as asserções intactas) de `ExperimentServiceTest` (start dos listeners), seguindo `<ClasseTestada>Test`. O mock de `ListConsumerGroupOffsetsResult` passa a responder só `partitionsToOffsetAndMetadata` e usa o padrão do Mockito no resto (achados do `/code-review`).

## T9. Documentação e verificação final

Regras: R21, R22. Critérios: CA1, CA9, CA10.

- [x] Atualizar as seções Stack, Estrutura e Testes do README: arquivos `.kts`, `buildSrc`, pacotes por componente, `specs/` e as suítes `test` e `testComponent`. Também foi ajustada a frase das 29 partições, que agora remete ao log do producer porque o teste deixou de imprimir o número. A seção Como rodar não precisou mudar.
- [x] Criar a seção 8, de exceções do projeto, no `CODING_STANDARDS.md`: estrutura por módulo, módulo de contrato como `api/` e campos nulos de `ArmStatusResponse`.
- [x] Rodar `gradlew.bat clean check --rerun-tasks` com Docker e conferir 0 testes pulados: 23 testes, 0 pulados.
- [x] Revisar o diff completo contra os invariantes da spec: tópicos, chaves, métricas, endpoints, propriedades e logs. As strings literais de produção são idênticas às de `1a6c47c`, exceto o `""` do `destroyMethod`. Nas properties, só mudou o `default.type`, e `compose.yaml`, `observability/` e `scripts/` não foram alterados.
- [x] Conferir a seção "Pronto quando" do `AGENTS.md`.
