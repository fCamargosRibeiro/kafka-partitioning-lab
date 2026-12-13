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

- [ ] Teste (vermelho): o template do `kafka-default-small-batch` tem `batch.size=1024` e nenhum particionador, e os outros não mudam (R21).
- [ ] Contrato, producer (template próprio), consumer (listener, `group=`), testes adaptados aos quatro braços.
- [ ] CODING_STANDARDS §8: a exceção da chave nula cita o braço novo.
- [ ] `gradlew.bat check` com Docker.

## T3. Teste de componente com os quatro braços

Regras: R22. Critério: CA4.

- [ ] O teste de componente publica e verifica os quatro braços nos dois protocolos, dentro do limite de 2 min.

## T4. Script com os quatro braços

Regras: R9, R9a, R10. Critério: CA5.

- [ ] Teste (vermelho): o `scenario-functions-test.sh` cobre a cauda com quatro braços, sem o "3" fixo.
- [ ] Lista de braços num lugar só, pasta padrão `continuo-quatro-bracos` e limite do start medido.
- [ ] Rodada curta de fumaça.

## T5. Comparativo com os quatro braços

Regras: R11. Critério: CA6.

- [ ] Teste (vermelho): o `comparativo-test.sh` com uma pasta de exemplo de quatro braços, e "—" para o braço ausente numa pasta antiga.
- [ ] Quarta cor (slot 4, `#f2a600`) e GIF conferido quadro a quadro.

## T6. Dashboard com o quarto braço

Regras: R12. Critério: CA7.

- [ ] Painéis por braço e percentis com o braço novo, conferidos no Grafana e no Prometheus.

## T7. Rodada de 10 min e README

Regras: R15, R16, R18a, R19. Critérios: CA8, CA9.

- [ ] Rodada `RATE=100 DURATION=10m scripts/run-scenario.sh 100 uniform` em `docs/results/continuo-quatro-bracos/100-uniform/`, com o comparativo.
- [ ] README com o braço novo, o resultado e a seção "Quando o round-robin não serve". `docs/README.md` com a bateria nova.

## T8. README em inglês

Regras: R17, R18. Critério: CA9.

- [ ] `README.en.md` traduzindo o README inteiro, com links mútuos no topo, e a exceção no CODING_STANDARDS §8.

## Fechamento

Critério: CA10.

- [ ] `gradlew.bat clean check --rerun-tasks` com Docker, sem testes pulados, e os testes em bash passando.
