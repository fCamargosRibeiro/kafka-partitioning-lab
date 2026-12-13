# Spec: braço com lotes menores, ordem por entidade, painel de lag e README em inglês

Status: **aprovada** (2026-12-13)

## Objetivo

Quatro mudanças sobre o experimento da spec [`particionamento-round-robin`](../particionamento-round-robin/spec.md):

1. **Braço com lotes menores.** Medir se reduzir o `batch.size` do producer padrão diminui as rajadas do `kafka-default` e aproxima a latência da do `round-robin`, sem trocar de particionador.
2. **Ordem por entidade.** Deixar claro na documentação que o round-robin, e qualquer envio sem chave, não serve quando a ordem dos eventos de uma mesma entidade importa.
3. **Painel "Lag total".** Corrigir a consulta do dashboard, que nunca mostrou dados.
4. **README em inglês.** Publicar uma versão em inglês do README.

## Contexto

- **Por que o lote mexe na distribuição.** Sem chave e sem particionador configurado, o producer usa o particionador sticky uniforme (KIP-794). Ele manda os eventos para a mesma partição até juntar `batch.size` bytes, e só então troca. Com o padrão de 16 KB e eventos de ~150 bytes, são ~100 eventos seguidos na mesma partição. Com 100 eventos/s, isso dá cerca de 1 s de rajada numa partição só, que uma thread de 2 mensagens/s leva ~50 s para consumir. Na rodada de 10 min, essa foi a causa do P99 de 181,2 s do `kafka-default`, contra 531 ms do `round-robin`.
- **O braço novo.** Com `batch.size=1024`, o sticky troca de partição a cada ~7 eventos. A hipótese é que a fila por partição encolhe na mesma proporção. Neste experimento, o lote menor não aumenta as requisições ao broker. Com `linger.ms=5` e um evento a cada 10 ms por tópico, cada lote já sai com um evento só. O `batch.size` muda apenas o momento em que o sticky troca de partição. Num fluxo maior, em que os lotes enchem antes do `linger.ms`, um `batch.size` menor mandaria mais requisições. Esse cenário fica fora daqui.
- **Ordem.** O Kafka só garante ordem dentro de uma partição. Para manter a ordem dos eventos de uma entidade, todos eles precisam cair na mesma partição, e isso exige uma chave com o id da entidade. Os braços sem chave (`round-robin`, `kafka-default` e o novo) espalham os eventos de uma mesma ordem de serviço por partições diferentes, consumidas por threads diferentes, e eles podem ser processados fora de ordem. A bateria anterior mostrou que a chave por id da ordem (`balanced`) ocupa as 100 partições e escala com o número de threads.
- **Painel "Lag total".** O dashboard consulta `experiment_lag_total`. O gauge `experiment.lag.total` é exposto como `experiment_lag`, porque o sufixo `_total` é reservado a contadores no formato do Prometheus, e o cliente o remove. O defeito vem do primeiro commit do projeto. Na rodada de 10 min, o Prometheus tem a série `experiment_lag` dos três braços.

## Decisões

Tomadas com o usuário em 2026-12-13:

- D1. O lote menor entra como um quarto braço, `kafka-default-small-batch`, ao lado dos três atuais e na mesma rodada.
- D2. O braço novo usa `batch.size=1024` (1 KB).
- D3. O README em inglês é um arquivo à parte, `README.en.md`. O `README.md` em português continua o principal, e os dois têm um link para o outro no topo.
- D4. Uma rodada nova de 10 min, com os quatro braços, numa pasta nova. A rodada de três braços fica como está, como histórico.

## Invariantes

- Os três braços atuais não mudam: tópico, chave, particionador, configuração do producer, listener, group e tag.
- `docs/results/` e `docs/evidence/` existentes não são alterados, inclusive `docs/results/round-robin-continuo/`.
- O formato dos campos do `/experiment/status` não muda. O braço novo aparece como mais um item da lista.
- O custo simulado, a concorrência por braço e o protocolo de group continuam configuráveis pelas variáveis atuais.

## Regras

### Contrato (`event-contract`)

- R1. O `ExperimentTopic` ganha o braço `KAFKA_DEFAULT_SMALL_BATCH` (`kafka-default-small-batch`), com o tópico `service-orders.kafka-default-small-batch`, 100 partições e a mesma configuração dos outros tópicos. A chave é nula. O `Topics` ganha a constante `KAFKA_DEFAULT_SMALL_BATCH`.
- R2. O `PartitioningStrategy` ganha `CLIENT_DEFAULT_SMALL_BATCH`: sem chave, particionador padrão do cliente e lotes menores. O valor de bytes não entra no contrato, que continua sem depender do cliente Kafka.

### Producer (`load-producer`)

- R3. O braço `kafka-default-small-batch` é publicado sem chave por um producer próprio, com `batch.size=1024` e sem particionador configurado. O resto da configuração é a do producer padrão (`linger.ms=5`). Os outros três braços continuam com os producers atuais.
- R4. O `--target` aceita `kafka-default-small-batch`, e o `all` passa a incluir os quatro braços.
- R5. O log de fim traz o braço novo com os mesmos campos dos outros (R10 da spec anterior).

### Consumer (`consumer`)

- R6. Um quarto listener, com id `kafka-default-small-batch`, group `partitioning-lab.kafka-default-small-batch` e a mesma concorrência dos outros, que sobe parado.
- R7. O `POST /experiment/start?group=` aceita `kafka-default-small-batch`. O `all` liga os quatro braços. O `detail` do 400 lista os cinco valores aceitos.
- R8. As métricas, o monitor de lag, a latência e o status valem para o braço novo, com tag `group=kafka-default-small-batch`.

### Script, comparativo e dashboard

- R9. O `scripts/run-scenario.sh` e o `scripts/scenario-functions.sh` trabalham com os quatro groups. O script espera os quatro vazios, espera as 400 partições com dono e estáveis por 10 s e espera o lag dos quatro zerar na cauda. A lista de braços fica num lugar só, e a quantidade de braços e de partições esperadas sai dela, sem o "3" fixo de hoje (`ARMS`, `assignment()`, `EXPECTED` e o fim do `wait_tail`). O `scenario-functions-test.sh` cobre a cauda com os quatro braços.
- R9a. O limite do `POST /experiment/start` cobre a subida dos quatro braços. Hoje são 60 s, dimensionados para 300 listeners. O valor novo é medido na fumaça e registrado no `tasks.md`.
- R10. A pasta padrão do script passa a ser `continuo-quatro-bracos` (com o sufixo do protocolo fora do clássico), para a rodada nova não sobrescrever `docs/results/round-robin-continuo/`.
- R11. O `Comparativo.java` mostra os quatro braços, na ordem do `ExperimentTopic`, com uma coluna por braço na tabela e uma linha por braço no GIF. A cor do braço novo é o slot 4 da paleta categórica clara da skill de visualização (amarelo, `#f2a600`). Os três primeiros braços mantêm as cores atuais. Os rótulos diretos e a legenda continuam, porque o amarelo tem contraste abaixo de 3:1 no fundo branco.
- R12. O dashboard mostra o braço novo em todos os painéis por braço e no painel de percentis.
- R13. O painel "Lag total" consulta `experiment_lag`, a série que o Prometheus realmente recebe.
- R14. Um teste garante que toda métrica `experiment_*` consultada no dashboard existe no scrape do `/actuator/prometheus` do consumer. O scrape é feito com as métricas de todos os braços já registradas. A comparação usa o nome da série como o Prometheus a grava, com sufixos como `_total`, `_bucket` e `_max`. Esse é o teste de regressão do R13: ele falha com a consulta atual, `experiment_lag_total`.

### Documentação

- R15. O `README.md` descreve o braço novo: o que muda no producer, por que o `batch.size` mexe na distribuição do sticky e o resultado medido.
- R16. O `README.md` ganha a seção "Quando o round-robin não serve", que explica:
  - que o Kafka só garante ordem dentro de uma partição;
  - que os braços sem chave espalham os eventos de uma mesma entidade por partições e threads diferentes;
  - que, quando a ordem por entidade importa, a saída é a chave com o id da entidade (alta cardinalidade), como no braço `balanced` da bateria anterior.
- R17. O `README.en.md` é a tradução completa do `README.md`, com os mesmos números, tabelas, links e GIF. Os dois têm no topo um link para o outro idioma.
- R18. O `CODING_STANDARDS` §8 registra a exceção do `README.en.md`, que fica em inglês, contra o §2, e acompanha o `README.md` a cada mudança. A exceção já registrada da chave nula em `ExperimentTopic.key()` passa a citar também o `kafka-default-small-batch`.
- R18a. O `README.md`, o `README.en.md` e o `docs/README.md` citam a pasta padrão nova do script (R10) e a bateria `continuo-quatro-bracos`. A `round-robin-continuo` continua descrita como a rodada de três braços.

### Rodada

- R19. Uma rodada `RATE=100 DURATION=10m scripts/run-scenario.sh 100 uniform`, com os quatro braços, gravada em `docs/results/continuo-quatro-bracos/100-uniform/`, com o comparativo. O README cita o resultado, confirmando ou refutando a hipótese do braço novo com os números medidos.

### Testes

- R20. TDD por task. Os testes seguem o `CODING_STANDARDS`.
- R21. O template do braço novo tem `batch.size=1024` e nenhum particionador configurado. Os templates dos outros braços não mudam. Verificado sem broker, como o R27 da spec anterior.
- R22. O teste de componente cobre os quatro braços nos dois protocolos: todos processam tudo, com percentis, pico de fila e métricas por braço no status e no registry. O limite de 2 min por protocolo continua.

## Critérios de aceitação

- CA1. O contrato tem o quarto braço, com estratégia e tópico, e os criadores de tópico o incluem pelo `ExperimentTopic.values()`. (R1, R2)
- CA2. O producer publica o braço novo sem chave, com `batch.size=1024` e sem particionador configurado. Os outros três não mudam. O teste do R21 passa. (R3, R21)
- CA3. `--target` e `group=` aceitam o braço novo, e o `all` inclui os quatro. Um valor inválido continua falhando no startup (producer) ou respondendo 400 (consumer), com o `detail` listando os cinco valores. (R4, R7)
- CA4. O teste de componente mostra os quatro braços processando tudo, com métricas, percentis e pico de fila, nos dois protocolos. (R6, R8, R22)
- CA5. O script roda com os quatro braços, com a lista de braços num lugar só, e grava na pasta nova, sem tocar em `docs/results/round-robin-continuo/`. O start não estoura o limite com os quatro braços. (R9, R9a, R10)
- CA6. O comparativo mostra os quatro braços na tabela e no GIF, com as cores do R11. (R11)
- CA7. O painel "Lag total" mostra os quatro braços no Grafana. O teste do R14 passa e falhava antes da correção. (R12, R13, R14)
- CA8. A rodada de 10 min com os quatro braços é gravada com GIF e tabela, e o README cita o resultado. (R19)
- CA9. O `README.md` tem o braço novo e a seção sobre ordem. O `README.en.md` traduz o README inteiro, e os dois se ligam no topo. As exceções estão no §8, e as pastas citadas na documentação batem com as de `docs/results/`. (R15–R18a)
- CA10. Com Docker disponível, `gradlew.bat clean check --rerun-tasks` passa sem nenhum teste pulado, e os testes em bash passam.

## Casos de erro

- `--target` ou `group` inválido: o producer falha no startup, e o consumer responde 400 com os cinco valores aceitos.
- Pasta de resultado da bateria antiga (três braços) no comparativo: o gerador lê o que existe, e o braço que falta aparece com "—".
- O lag de um braço não zera dentro do limite: `TIMEOUT` no `producer.txt` e "> limite" no comparativo, como hoje.

## Fora de escopo

- Outros valores de `batch.size`, mudar o `linger.ms`, ou um fluxo em que os lotes enchem antes do `linger.ms` e o lote menor manda mais requisições ao broker.
- Mudar os três braços atuais ou reprocessar as rodadas antigas.
- Voltar com o braço `balanced` (chave por id da ordem). A seção sobre ordem cita o resultado da bateria anterior.
- Traduzir as specs, o `docs/README.md` e as evidências.

## Entrega

- Branch `lotes-menores-e-readme-ingles`, criada a partir da `main`. Um commit por task, com autorização explícita e conferindo o stage antes. Push e PR só com autorização.
