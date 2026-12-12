# Spec: pendências da padronização

Status: **concluída** (2026-12-12)

Origem: seção "Fora de escopo" de [`specs/padronizacao-codigo/spec.md`](../padronizacao-codigo/spec.md). São dois bugs que já existiam antes da padronização, encontrados pelo `/code-review`, e um desvio da regra de inversão de dependência, encontrado na verificação final.

## Objetivo

Corrigir os três pontos com a menor mudança possível. Cada correção vem com um teste que falha antes dela. Fora o que cada item descreve, o comportamento do experimento não muda.

## Invariantes

Valem os invariantes da spec da padronização: tópicos, chaves, métricas, propriedades, argumentos do producer, logs usados pelo script, `compose.yaml`, `observability/` e `scripts/`. Também não mudam:

- As respostas de `POST /experiment/start` para `group` igual a `balanced`, `by-type-status`, `both` ou omitido (que vale `both`).
- O `ExperimentTopic.fromArm`, que continua lançando `IllegalArgumentException` para um braço desconhecido. O `LoadProperties` usa esse comportamento para falhar no startup com um `--target` inválido.
- A lógica do `TopicResetter`: apagar só os tópicos que existem, tentar criar de novo enquanto a exclusão assíncrona não termina (até 60 tentativas, a cada 500 ms) e esperar todas as partições terem líder (até 30 s).

## Regras

### P1. Interrupção no monitor de drain

- R1. Se a leitura de offsets de um braço for interrompida (`InterruptedException`), o `DrainMonitor.monitor()` restaura o sinal de interrupção da thread e encerra a rodada, sem consultar os braços seguintes.
- R2. Os outros erros de leitura (tópico inexistente, broker fora do ar, timeout) continuam como hoje: log em debug e nova tentativa na próxima rodada, passando para o próximo braço.

### P2. `group` inválido em `POST /experiment/start`

- R3. O `ExperimentTopic` ganha `Optional<ExperimentTopic> findByArm(String arm)`, que retorna vazio para um braço desconhecido. O `fromArm` passa a usar o `findByArm`, e o comportamento dele não muda.
- R4. Com um `group` diferente de `balanced`, `by-type-status` e `both`, o `POST /experiment/start` responde **400** com corpo `ProblemDetail` (RFC 9457, `application/problem+json`). O `detail` cita o valor recebido e os valores aceitos. Nenhum listener é ligado e nenhum start é marcado.
- R5. A validação não usa exceção para controle de fluxo: o controller decide com o `findByArm`.

### P3. `AdminClient` do `TopicResetter`

- R6. O `load-producer` passa a ter um bean `AdminClient`, criado a partir do `KafkaAdmin`, numa configuração package-private do componente `load` e sem o fechamento automático do Spring.
- R7. O `TopicResetter` recebe o `AdminClient` pelo construtor e o fecha no `@PreDestroy`, com timeout curto (2 s). Não há `AdminClient.create` no `TopicResetter`.
- R8. A lógica de reset descrita nos invariantes não muda.

### Testes e documentação

- R9. P1 e P2 são bugs: cada um ganha um teste de regressão que falha no código atual e passa depois da correção.
- R10. P3 ganha um teste unitário do `TopicResetter` com um `AdminClient` falso, cobrindo três casos: apaga só os tópicos que existem, tenta criar de novo enquanto o nome ainda está ocupado, e espera os líderes.
- R11. Os testes seguem o `CODING_STANDARDS`: nomes `dado…_quando…_deve…`, Given / When / Then, sem `ArgumentCaptor`, sem `lenient()` e sem stubs sem uso.
- R12. O README documenta a resposta 400 do `POST /experiment/start`. A seção "Fora de escopo" da spec da padronização passa a apontar para esta spec.

## Critérios de aceitação

- CA1. Com a thread interrompida durante a leitura do primeiro braço, `monitor()` termina com o sinal de interrupção ainda ligado e sem consultar os offsets do segundo braço. O teste falha antes da correção. (R1, R9)
- CA2. Um erro comum de leitura num braço não impede a leitura do outro na mesma rodada. (R2)
- CA3. `findByArm` retorna o braço para `balanced` e `by-type-status` e vazio para um valor desconhecido. `fromArm` continua lançando `IllegalArgumentException` com a mensagem atual. (R3)
- CA4. `POST /experiment/start?group=balance` responde 400, `application/problem+json`, com `detail` citando `balance` e os valores aceitos, sem ligar nenhum listener. O teste falha antes da correção, que responde 500. (R4, R5, R9)
- CA5. `POST /experiment/start` com `group=both`, `balanced`, `by-type-status` ou omitido continua respondendo 200 com a lista de braços. O teste de componente cobre `both`. (invariantes)
- CA6. O `TopicResetter` não cria `AdminClient`, recebe o cliente pelo construtor e o fecha no `@PreDestroy`. Os testes unitários de R10 passam. (R6–R8, R10)
- CA7. `gradlew.bat clean check --rerun-tasks`, com Docker, passa com os testes de componente executados e nenhum pulado.
- CA8. As strings literais de produção, o `application.properties` dos dois módulos e os arquivos `compose.yaml`, `observability/` e `scripts/` só mudam no que R1–R7 exigem.

## Casos de erro

- Sem Docker, os testes de componente são pulados. Esse resultado não conta para o CA7.
- Se algum teste de regressão passar no código atual, ele não reproduz o bug e precisa ser refeito antes da correção.

## Fora de escopo

- Validar outros parâmetros ou endpoints.
- Mudar o `LoadProperties`, que continua falhando no startup com um `target` inválido.
- Trocar a lógica do `TopicResetter` pelos métodos do `KafkaAdmin`. O `createOrModifyTopics` não detecta um tópico que ainda está sendo apagado (Q31).

## Entrega

- Branch `pendencias-padronizacao`, criada a partir da `padronizacao-codigo`. Um commit por task, cada um com autorização explícita, conferindo o stage antes. Sem push e sem merge.
