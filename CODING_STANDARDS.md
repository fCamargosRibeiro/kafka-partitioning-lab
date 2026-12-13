# Padrões de Codificação

Padrões de stack, organização, nomes e boas práticas deste projeto. Se uma spec aprovada exigir algo diferente, seguir a spec e registrar o motivo.

## 1. Stack

- Java 25+
- Spring Boot
- Gradle com Kotlin DSL (`build.gradle.kts`) e Gradle Wrapper
- JUnit 5 e Mockito
- Lombok
- SLF4J para logs

Não adicionar dependência sem justificativa na spec.

## 2. Idioma

- Código (pacotes, classes, métodos, variáveis): inglês.
- Nomes de métodos de teste: inglês, no padrão da seção 4.
- Specs, documentação e README: português.

## 3. Organização

O projeto é organizado por componente (package-by-component), nunca por camada técnica. Não existem pacotes `controller/`, `service/`, `repository/` ou `dto/` na raiz.

```text
<projeto>/                      # kebab-case: order-service, payment-api
├── AGENTS.md
├── CODING_STANDARDS.md
├── README.md
├── specs/<feature>/
│   ├── spec.md
│   └── tasks.md
├── docs/
└── src/
    ├── main/java/<pacote-raiz>/<componente>/
    ├── test/                   # unitários
    ├── test-integration/       # integração
    ├── test-component/         # componente (ponta a ponta)
    └── test-commons/           # providers e fixtures compartilhados
```

Estrutura de um componente:

```text
order/
├── api/                        # contrato público
│   ├── OrderComponent.java
│   ├── OrderRequest.java
│   └── OrderResponse.java
├── OrderComponentImpl.java     # implementa OrderComponent
├── OrderService.java           # regras de negócio
└── OrderRepository.java        # só se houver persistência
```

Regras:

- Só o que está em `api/` é público. O resto é package-private.
- Um componente usa outro apenas pelo `api/` dele.
- `Repository`, `Consumer`, `PropertiesLoader` e `AppExceptionCode` só existem quando forem necessários.

## 4. Nomes

| Tipo | Padrão | Exemplo |
|---|---|---|
| Projeto | kebab-case | `order-service` |
| Pacote do componente | capacidade de negócio, singular, minúsculo | `order` |
| Contrato do componente | `<Feature>Component` | `OrderComponent` |
| Entrada e saída | `<Feature>Request`, `<Feature>Response` | `OrderRequest` |
| Implementação | `<Feature>ComponentImpl` | `OrderComponentImpl` |
| Regras de negócio | `<Feature>Service` | `OrderService` |
| Persistência | `<Feature>Repository` | `OrderRepository` |
| Consumo de eventos | `<Feature>Consumer` | `OrderConsumer` |
| Códigos de erro | `<Feature>AppExceptionCode` | `OrderAppExceptionCode` |
| Classe de teste | `<ClasseTestada>Test` | `OrderServiceTest` |
| Método de teste | `given<Context>_when<Action>_then<Outcome>` | `givenMissingHeader_whenRequestArrives_thenGeneratesCorrelationId` |
| Provider de teste | `<Entidade>Provider` | `OrderProvider` |

Outros nomes:

- Nomes revelam intenção. Nada de abreviações nem nomes genéricos como `Manager`, `Helper`, `Utils` ou `Data`.
- Booleanos começam com `is`, `has` ou `can`.
- Métodos são verbos (`calculateTotal`), classes são substantivos (`OrderService`).

## 5. SOLID

**S: Responsabilidade única.** Cada classe tem um único motivo para mudar. `Service` concentra regras de negócio, `Repository` só persiste, `Consumer` só recebe a mensagem e delega. Mais de 5 dependências no construtor é sinal para dividir a classe.

**O: Aberto/fechado.** Um novo comportamento entra como uma nova implementação de interface, e não como mais um `if`/`switch` sobre tipo. Aplicar só quando a variação já existe de fato, não por antecipação.

**L: Substituição de Liskov.** Toda implementação cumpre o contrato da interface: nada de `UnsupportedOperationException`, nem de exigir mais ou entregar menos que o contrato. Preferir composição a herança.

**I: Segregação de interfaces.** Interfaces pequenas, pensadas para quem as usa. `<Feature>Component` expõe só o que outros componentes realmente consomem.

**D: Inversão de dependência.** Dependências chegam pelo construtor, nunca são criadas com `new` dentro da classe. Entre componentes, depender sempre do `api/`. Não criar interface para toda classe interna: só na fronteira do componente ou quando existe mais de uma implementação.

## 6. Boas práticas

Simplicidade:

- KISS: a solução mais simples que atende a spec.
- YAGNI: nada de código para cenários futuros que a spec não pede.
- DRY com critério: extrair duplicação quando for a mesma regra. Duplicação que só é parecida pode ficar.

Código:

- Métodos curtos, com uma única responsabilidade.
- Guard clauses no lugar de `if` aninhado.
- `record` para `Request`, `Response` e objetos de valor. Campos `final` sempre que possível.
- Não retornar `null`. Usar `Optional` em buscas que podem não encontrar, nunca como parâmetro ou campo.
- Comentários explicam o porquê, não o quê.

Spring:

- Injeção por construtor (`final` + `@RequiredArgsConstructor` ou construtor explícito). Proibido `@Autowired` em campo.
- `@Transactional` no `Service`.
- Lombok só para boilerplate real (`@RequiredArgsConstructor`, `@Slf4j`). Não usar `@Data` em entidades JPA.

Erros:

- Nunca engolir exceções.
- Não usar exceção para controle de fluxo.
- Erros de negócio usam o `AppExceptionCode` do componente.
- Logar a exceção uma vez só, no ponto em que ela é tratada, sem logar e relançar.

Logs:

- SLF4J com placeholders: `log.info("Order created: {}", orderId)`.
- Nunca logar credenciais, tokens, chaves Pix ou dados pessoais.

## 7. Testes

| Suíte | Pasta | Escopo |
|---|---|---|
| Unitário | `src/test/` | Uma classe, dependências mockadas, sem Spring |
| Integração | `src/test-integration/` | Banco, endpoints, clientes HTTP. Preferir slices (`@WebMvcTest`, `@DataJpaTest`, `@RestClientTest`) a `@SpringBootTest` |
| Componente | `src/test-component/` | Fluxo ponta a ponta, persistência e eventos |
| Compartilhado | `src/test-commons/` | Providers e fixtures |

Padrões:

- Corpo do teste em Given / When / Then.
- `@ExtendWith(MockitoExtension.class)` quando houver mocks.
- `assertThrows` para erros esperados.
- Objeto com três ou mais atributos relevantes ganha um provider em `src/test-commons/`.
- Cobrir happy path, erros e casos de borda de cada critério de aceitação.

Proibido:

- `ArgumentCaptor`
- `lenient()`
- Stubs sem uso
- Estado compartilhado entre testes
- `assertNotNull` como única validação

## 8. Exceções deste projeto

Desvios do padrão aprovados nas specs (`specs/padronizacao-codigo/spec.md`, salvo indicação), com o motivo de cada um.

- **Estrutura por módulo.** O projeto tem três módulos Gradle: `event-contract`, `load-producer` e `consumer`. São dois executáveis e um contrato compartilhado entre eles. A estrutura da seção 3 (`src/main`, `src/test`, `src/test-integration`, `src/test-component`, `src/test-commons`) vale dentro de cada módulo, e uma pasta de suíte só existe quando tem teste. As suítes ficam no convention plugin do `buildSrc`.
- **Módulo de contrato como `api/`.** Todo o `event-contract` é contrato público e fica num pacote único, `com.partitioninglab.serviceorder.api`, com todas as classes públicas. Os providers compartilhados ficam no `src/test-commons` desse módulo e chegam aos outros pelo `java-test-fixtures`.
- **Campos nulos em `ArmStatusResponse`.** Os campos `drainSeconds`, `assignmentSettledSeconds` e `stableDrainSeconds` ficam nulos enquanto o braço não terminou. Os campos `latencyP50Ms`, `latencyP95Ms`, `latencyP99Ms` e `latencyMaxMs` ficam nulos antes do primeiro evento processado (spec `specs/particionamento-round-robin/spec.md`, R17). Isso faz parte do contrato JSON do `GET /experiment/status`, que o script dos cenários lê. Os métodos internos continuam sem retornar `null` e usam `Optional`.
- **Interfaces internas `Ticker` e `EventSender` no `load-producer`.** Cada uma tem uma só implementação (`SystemTicker` e `KafkaEventSender`), contra a seção 5.D. Elas existem porque há uma chamada por elas: o `PacedPublisher` pede o relógio e o envio pelas interfaces, e não chama direto o relógio do sistema nem o Kafka. Assim, os testes controlam o tempo e os envios sem broker (spec `specs/particionamento-round-robin/spec.md`, R28). Quem não passa por essa chamada usa a classe concreta: o `LoadRunner` recebe o `KafkaEventSender`, porque usa o `flush` e os histogramas, que não fazem parte do envio.
- **Chave nula em `ExperimentTopic.key()`.** Nos braços `round-robin`, `kafka-default` e `kafka-default-small-batch`, a chave é `null`, contra a seção 6. É assim que o producer do Kafka envia sem chave, e o `null` vai direto para o `send` (spec `specs/particionamento-round-robin/spec.md`, R2; spec `specs/lotes-menores-e-readme-ingles/spec.md`, R1).
- **Nomes em português em `scripts/`.** O `Comparativo.java` e o `comparativo-test.sh` têm nome em português, contra a seção 2. O nome do gerador é fixado pela spec (`specs/particionamento-round-robin/spec.md`, R24), e o teste segue o nome dele. O código dentro deles segue o padrão.
- **`README.en.md` em inglês.** É a tradução do `README.md` para leitores de fora, contra a seção 2. Acompanha o `README.md` a cada mudança, com os mesmos números, tabelas, links e GIF (spec `specs/lotes-menores-e-readme-ingles/spec.md`, R17 e R18).
