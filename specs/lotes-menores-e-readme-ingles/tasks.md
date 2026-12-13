# Tasks: braço com lotes menores, ordem por entidade, painel de lag e README em inglês

Spec: [spec.md](spec.md). Cada task começa pelo teste que falha, recebe a menor mudança que o faz passar e vira um commit na branch `lotes-menores-e-readme-ingles`, com autorização explícita e conferindo o stage antes. No fim de cada task, `gradlew.bat check` passa com Docker e com os testes de componente executados.

## T1. Painel "Lag total" e teste das métricas do dashboard

Regras: R13, R14. Critério: CA7 (consulta e teste).

Seam: o teste de componente existente, que lê o `/actuator/prometheus` pelo MockMvc com o contexto inteiro no ar (as métricas dos braços são registradas na subida) e compara com as consultas do `partitioning-experiment.json`.

- [x] Teste (vermelho): toda métrica `experiment_*` citada nas consultas do dashboard existe no scrape. Falhou só com `experiment_lag_total`: as outras 6 métricas consultadas existem. O teste lê o dashboard pelo caminho relativo à pasta do módulo e só compara as séries `experiment_*`, para a falha listar só o que importa.
- [x] Correção: os dois painéis de lag total ("Lag total agora" e "Lag total por braço") consultam `experiment_lag`.
- [x] Conferência: a consulta nova traz os três braços na janela da rodada de 10 min, no Prometheus e pela API do Grafana (`/api/ds/query`), que recarregou o dashboard sozinho. Os valores batem com o `lag.csv` (o `by-type-status` passa de 26 mil).
- [x] `gradlew.bat check` com Docker: 74 testes, 0 falhas, 0 pulados (o teste novo roda nos dois protocolos).
- [x] Correções da revisão: o JSON do dashboard é input da task `testComponent`, que passa o caminho absoluto pela propriedade `dashboard.path` (uma mudança só no JSON não deixa mais a task UP-TO-DATE). O teste lê só os `expr` do JSON com Jackson, e a regex aceita o nome inteiro do Prometheus (`[a-zA-Z0-9_:]`). Conferido: com `experiment_lag_total` de volta no painel, a task roda de novo sem `--rerun` e o teste falha. Sem Docker o teste é pulado, como o resto do teste de componente (aceito).
- [x] Instabilidade com KIP-848, fora do escopo desta spec: o teste de drain falhou 2 vezes em 24 execuções, com o `kafka-default` sem drenar em 60 s depois de um `OffsetCommit failed ... stale member epoch` na redistribuição. Causa não confirmada. O teste passou a imprimir o status e o lag e os processados por partição quando a espera estoura, para a próxima falha dizer onde o lag ficou preso.

## T2. Quarto braço no contrato, no producer e no consumer

Regras: R1–R8, R18 (chave nula), R21. Critérios: CA1–CA3.

- [x] Teste (vermelho): o template do `kafka-default-small-batch` tem `batch.size=1024` e nenhum particionador, e os outros três não têm `batch.size` (R21). Falhou na compilação, sem o braço no contrato; o `ExperimentTopicTest` ganhou o braço novo (tópico, chave nula e estratégia).
- [x] Contrato (`KAFKA_DEFAULT_SMALL_BATCH`, `CLIENT_DEFAULT_SMALL_BATCH`), producer (bean `smallBatchKafkaTemplate`, escolhido pela estratégia no `ArmTemplates`), consumer (quarto listener). O `group=` e o `detail` do 400 já saíam do enum; o `ExperimentControllerTest` cobre o braço novo e o `detail`. O `TopicResetterTest` passou a esperar quatro tópicos. O log de fim do producer já sai por tópico (R5).
- [x] CODING_STANDARDS §8: a exceção da chave nula cita o braço novo.
- [x] `gradlew.bat check` com Docker: 78 testes, 0 falhas, 0 pulados.

## T3. Teste de componente com os quatro braços

Regras: R22. Critério: CA4.

- [x] O teste de componente publica nos quatro braços (o braço novo com um template de 1 KB, como no load-producer) e espera os quatro `DRAINED`. Foi o vermelho do listener: sem ele, o braço novo ficou `IDLE`. O diagnóstico já mostrou o efeito do lote menor: no `kafka-default`, 74 eventos por partição; no braço novo, de 5 a 20. Passa nos dois protocolos, dentro do limite de 2 min.

## T4. Script com os quatro braços

Regras: R9, R9a, R10. Critério: CA5.

- [x] Teste (vermelho): o `scenario-functions-test.sh` cobre a lista de braços (`ARMS`, `arm_count`, `group_args`) e a cauda com quatro braços. Com o "3" fixo, os quatro prontos estouravam o limite e três de quatro encerravam a cauda sem TIMEOUT.
- [x] A lista de braços fica no `scenario-functions.sh`; o `run-scenario.sh` tira dela os groups vazios, o `--describe` da atribuição, as 400 partições esperadas e o `tailSeconds.txt`. Pasta padrão `continuo-quatro-bracos` (com o sufixo do protocolo fora do clássico). O script mostra quanto o start levou.
- [x] Fumaça (`RATE=100 DURATION=30s`, 100 threads, pasta descartável e apagada depois): start dos 400 listeners em 9 s, então o limite de 60 s fica (R9a); atribuição estável em 22 s; os quatro braços `DRAINED`, com 22 amostras cada no `lag.csv` e 400 threads no `threads.txt`. Cauda: round-robin 1 s, by-type-status 62 s, kafka-default 83 s, kafka-default-small-batch 9 s. O producer espalhou o braço novo pelas 100 partições (máx. 65 por partição, contra 222 no kafka-default).

## T5. Comparativo com os quatro braços

Regras: R11. Critério: CA6.

- [x] Teste (vermelho): o exemplo do `comparativo-test.sh` passou a ter os quatro braços (tabela esperada com quatro colunas) e ganhou o caso da pasta antiga, de três braços, com "—" no braço que falta. Falharam 6: a tabela e as linhas conferidas tinham só três colunas.
- [x] `ARMS` com os quatro braços e a quarta cor (slot 4, `#f2a600`). A margem direita do GIF passou de 150 para 220 px, para o rótulo direto `kafka-default-small-batch` caber. A falta de dados de um braço já virava "—". Os quadros do meio e do fim foram conferidos a olho: legenda numa linha, rótulos sem corte e empilhados quando as pontas coincidem.
- [x] Correções da revisão: com `TIMEOUT`, "> limite" só aparece no braço que rodou (está no `status.json` ou no `lag.csv`) e não zerou o lag; o braço que não existia na rodada continua "—". Teste de regressão: pasta de três braços com `TIMEOUT`, que mostrava "> limite" no `kafka-default-small-batch`. O `TopicResetterTest` passou a conferir a recriação dos quatro tópicos, e o teste de componente lê `dashboard.path` só nos testes do dashboard, com mensagem clara quando falta.
- [x] Correção da revisão (`4d2eef8`): a legenda do GIF só lista os braços que têm amostra no `lag.csv`; numa pasta de três braços, o amarelo do `kafka-default-small-batch` não aparece. Teste de regressão no `comparativo-test.sh` (caso 11).

## T6. Dashboard com o quarto braço

Regras: R12. Critério: CA7.

- [x] Teste (vermelho): cada filtro por thread do dashboard (`name=~`) casa com as threads de um braço só, e todo braço tem o seu painel. Falhou com `kafka-default-.*`, que também pegava as threads `kafka-default-small-batch-N`: com o braço novo, o painel do `kafka-default` mostraria 200 threads.
- [x] Os filtros por thread passam a `<braço>-[0-9]+`. Entram três painéis do braço novo (throughput por thread, processados por partição e lag por partição); as linhas por braço passam de três painéis de largura 8 para quatro de largura 6. Os painéis por `group` já mostravam o braço novo.
- [x] Conferido pela API do Grafana com os dados da fumaça: 100 threads em cada filtro, 100 partições no lag do braço novo e os quatro braços no lag total.
- [x] Correção da revisão (`4d2eef8`): o teste dos filtros por thread saiu do teste de componente para a suíte de unitários (`DashboardThreadFilterTest`), porque só lê o JSON do dashboard e não precisa de Docker.

## T7. Rodada de 10 min e README

Regras: R15, R16, R18a, R19. Critérios: CA8, CA9.

- [x] Rodada `RATE=100 DURATION=10m scripts/run-scenario.sh 100 uniform` em `docs/results/continuo-quatro-bracos/100-uniform/`, sem TIMEOUT, com o comparativo. Start em 10 s, atribuição estável em 18 s. P99: round-robin 509 ms, kafka-default-small-batch 9,7 s, kafka-default 128,0 s, by-type-status 1.228,8 s. Maior fila numa partição: 1, 65, 444 e 2.972. O GIF foi conferido a olho (quadro do meio e o último).
- [x] README com o braço novo na tabela de braços, o resultado de quatro braços, a rodada de três braços como histórico (tabela e link do GIF) e a seção "Quando o round-robin não serve". `docs/README.md` com a bateria nova na árvore e o "Reproduzir" com o comando atual (os comandos das baterias de drain não existem mais).

## T8. README em inglês

Regras: R17, R18. Critério: CA9.

- [x] `README.en.md` traduzindo o README inteiro, com links mútuos no topo: as mesmas 11 seções, 55 linhas de tabela e os mesmos links, com a âncora da bateria anterior em inglês. Os números usam a notação em inglês (ponto decimal, vírgula de milhar); os rótulos do GIF, em português, são explicados abaixo dele. A exceção está no CODING_STANDARDS §8.

## Fechamento

Critério: CA10.

- [x] `gradlew.bat clean check --rerun-tasks` com Docker: 80 testes, 0 falhas, 0 pulados. `scenario-functions-test.sh` e `comparativo-test.sh` passam.

## Revisão geral

- [x] Os critérios CA1 a CA10 foram conferidos contra o código, os testes e a documentação. A única lacuna foi de cobertura no CA3: nenhum teste do producer conferia o `--target` do braço novo. O `LoadPropertiesTest` ganhou três testes: `kafka-default-small-batch` resolve só o braço novo, `all` resolve os quatro, e um valor desconhecido falha nomeando o valor. Eles passaram de primeira, porque o comportamento já vinha do enum.
- [x] O comparativo da rodada de quatro braços, gerado de novo com o `Comparativo.java` atual (depois do `4d2eef8`), saiu idêntico ao gravado, na tabela e no GIF.
