# Tasks: pendências da padronização

Spec: [spec.md](spec.md). Cada task começa pelo teste que falha, recebe a menor correção que o faz passar e vira um commit na branch `pendencias-padronizacao`, com autorização explícita e conferindo o stage antes. No fim de cada task, `gradlew.bat check` passa com Docker e com os testes de componente executados.

## P1. Interrupção no monitor de drain

Regras: R1, R2, R9, R11. Critérios: CA1, CA2.

- [x] Teste (vermelho): no `DrainMonitorTest`, a leitura de offsets do primeiro braço é interrompida: o fake interrompe a thread e devolve um future que nunca completa. O teste verifica que `monitor()` termina com o sinal ligado e sem consultar o segundo braço. Falhou no código atual ("Expecting value to be true but was false").
- [x] Teste: um erro comum (`TimeoutException` do Kafka, que chega como `ExecutionException`) no primeiro braço não impede a leitura do segundo. Passa no código atual.
- [x] Correção: tratar o `InterruptedException` à parte no `monitor()`, restaurando o sinal e encerrando a rodada. Os stubs do `AdminClient` no teste viraram um fake, para o caso interrompido não deixar stub sem uso.
- [x] O teste do bug passa a passar, e os 8 testes do monitor continuam passando. Com o `check`, são 25 testes e 0 pulados.

## P2. `group` inválido em `POST /experiment/start`

Regras: R3–R5, R9, R11, R12. Critérios: CA3–CA5.

- [x] Teste: `findByArm` retorna o braço para os valores conhecidos e vazio para um desconhecido. `fromArm` continua lançando `IllegalArgumentException` com a mensagem atual. A suíte `test` do `event-contract` é criada para isso. Vermelho na compilação (`findByArm` não existia). O módulo passou a importar o BOM do Boot só para as versões de teste.
- [x] Teste (vermelho): `POST /experiment/start?group=balance` responde 400, `application/problem+json`, com `detail` citando o valor e os aceitos, e não chama `start`. O teste fica em `consumer/src/test-integration/` (primeiro teste dessa suíte, que passa a declarar o `spring-boot-starter-webmvc-test` já usado no projeto), com `@WebMvcTest` e o `ExperimentService` mockado. Falhou no código atual com `IllegalArgumentException: Braço desconhecido: balance` (500).
- [x] Correção: `findByArm` no `ExperimentTopic`, `fromArm` reaproveitando o `findByArm`, e o controller validando o `group` e respondendo 400 com `ProblemDetail`.
- [x] Os valores válidos continuam respondendo 200: o teste do controller cobre `both`, omitido e um braço, e o teste de componente segue cobrindo `both`.
- [x] README: documentar a resposta 400 do `POST /experiment/start`.

## P3. `AdminClient` do `TopicResetter`

Regras: R6–R8, R10, R11. Critério: CA6.

- [x] Teste: `TopicResetterTest`, com um `AdminClient` falso injetado no construtor, cobrindo três casos: apaga só os tópicos que existem, tenta criar de novo enquanto aparece `TopicExistsException`, e espera os líderes. Ele falha na compilação até o construtor receber o `AdminClient`. Vermelho na compilação. Ficaram 5 casos: os três previstos, mais criar sem apagar quando nenhum tópico existe e fechar o cliente em 2 s no `@PreDestroy`.
- [x] Correção: bean `AdminClient` (`topicResetAdminClient`) no `LoadAdminConfig`, configuração package-private do componente `load`, sem fechamento automático do Spring. O `TopicResetter` recebe o cliente pelo construtor e o fecha no `@PreDestroy` em 2 s, sem mudar a lógica.
- [x] Smoke test do producer com broker inexistente: o contexto sobe, e o bean é criado e fechado sem erro. Com `localhost:1`: o contexto subiu em 0,9 s com um único `AdminClient`, o reset falhou no `listTopics` como antes, e o cliente foi fechado logo no shutdown.

## Fechamento

Critérios: CA7, CA8.

- [x] `gradlew.bat clean check --rerun-tasks` com Docker: 37 testes, 0 pulados, com os 2 testes de componente executados.
- [x] Comparar com a `padronizacao-codigo` as strings literais de produção, as properties e os arquivos `compose.yaml`, `observability/` e `scripts/`. Properties, `compose.yaml`, `observability/` e `scripts/` não mudaram. Os literais de produção só mudam na constante `BOTH`, que tem o mesmo valor, na mensagem do 400 (R4) e no `destroyMethod = ""` do bean novo (R6).
- [x] Na spec da padronização, fazer a seção "Fora de escopo" apontar para esta spec, e marcar esta spec como concluída.
