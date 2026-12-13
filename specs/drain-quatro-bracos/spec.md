# Spec: bateria de drain com os quatro braços

Status: **aprovada** (2026-12-13)

## Objetivo

Preencher com números medidos as tabelas do README que não têm o braço `kafka-default-small-batch`:

1. **Rodada contínua de três braços.** A rodada de quatro braços (`docs/results/continuo-quatro-bracos/`) já repetiu essa rodada com o braço novo. A tabela de três braços sai do README, e a rodada antiga fica só como link.
2. **Bateria de drain com pré-carga.** Ela comparava `balanced` e `by-type-status` e foi medida antes dos braços atuais existirem. Uma bateria nova de drain, completa, mede os quatro braços atuais em todos os cenários da antiga: protocolo clássico, KIP-848 com heartbeat de 5 s e de 1 s, e rebalance com uma segunda instância.

## Contexto

- **Drain com pré-carga.** O producer publica 100 mil eventos por tópico com o consumer parado; o start liga os listeners, e cada braço mede o tempo até o lag zerar (`drainSeconds` no `/experiment/status`). O custo por mensagem era de 5 ms. Nesse modo não há fila se formando ao longo do tempo: o que pesa é a mensagem mais carregada por thread, e o piso do drain é a partição mais cheia.
- **O que ainda existe.** O consumer continua medindo `drainSeconds`, `assignmentSettledSeconds` e `stableDrainSeconds`. O producer não tem mais `--events`, mas faz a pré-carga com `--rate` e `--duration` com o consumer parado (por exemplo, 2.000 eventos/s durante 50 s dão 100 mil). O `run-scenario.sh` só tem o modo contínuo.
- **A taxa da pré-carga muda o sticky.** No `kafka-default` e no `kafka-default-small-batch`, o sticky troca de partição quando o lote enche ou o `linger.ms` vence. A uma taxa alta, os lotes enchem antes do `linger.ms`, e a distribuição fica diferente da rodada contínua a 100 eventos/s. Por isso a taxa da pré-carga é fixa e registrada.
- **O braço `balanced`.** Ele saiu do experimento na spec `particionamento-round-robin`. As tabelas antigas, com o `balanced`, continuam no README como registro.

## Decisões

Propostas, a confirmar na aprovação:

- D1. A tabela "Rodada com três braços" sai do README e do `README.en.md`. A seção vira um parágrafo com o link para `docs/results/round-robin-continuo/`.
- D2. A bateria nova é completa, como a antiga: os quatro cenários (10 e 50 threads, `uniform` e `skewed`) em três configurações (clássico, KIP-848 com heartbeat de 5 s e KIP-848 com heartbeat de 1 s), mais o rebalance (10 threads, `uniform`, segunda instância ligada em t+20 s) nas mesmas três configurações. São 15 rodadas.
- D3. A pré-carga é de 100 mil eventos por tópico, a 2.000 eventos/s durante 50 s, com o consumer parado. O custo por mensagem é de 5 ms.
- D4. A tabela "Validação no lab" não é refeita: ela compara o order-service com o lab, e o braço novo nunca rodou no order-service. Ela continua como registro.
- D5. O `balanced` não volta. A bateria nova tem os quatro braços atuais, e o README compara com o `balanced` antigo só no texto, citando os números da bateria antiga.

## Invariantes

- `docs/results/` e `docs/evidence/` existentes não são alterados.
- O modo contínuo do `run-scenario.sh` continua igual, com os mesmos argumentos, variáveis, padrões e arquivos.
- O contrato, o producer e o consumer não mudam de comportamento. O formato do `/experiment/status` não muda.

## Regras

### Script

- R1. O `run-scenario.sh` ganha o modo drain, escolhido por `MODE=drain` (o padrão continua `MODE=continuo`). No modo drain, ele espera os groups vazios, recria os tópicos, publica a pré-carga com o consumer parado, sobe o consumer, faz o start com `group=all` e espera os quatro braços chegarem a `DRAINED`, até 30 min.
- R1a. No modo drain, um terceiro argumento opcional liga uma segunda instância do consumer na porta 8081, com a mesma concorrência, depois de tantos segundos do start, e faz o start nela com `group=all`. O instante real fica no `producer.txt`, e o cenário ganha o sufixo `-rebalance`. O drain vale o medido pela 8080, que marcou o instante zero. As duas instâncias são encerradas de forma graciosa, também na saída por erro. No modo contínuo, o terceiro argumento continua recusado.
- R2. A pré-carga usa `EVENTS` (padrão 100000) e `PRELOAD_RATE` (padrão 2000) eventos por segundo em cada tópico. A duração é `EVENTS / PRELOAD_RATE`, e um valor que não divide exato é recusado antes de qualquer passo.
- R3. A pasta padrão do modo drain é `drain-quatro-bracos-classic` ou `drain-quatro-bracos-consumer`, pelo protocolo; `BATTERY` troca o nome. O modo drain grava `producer.txt`, `status.json` e `threads.txt`, como as baterias de drain antigas, e o `threads.txt` junta as threads das duas instâncias no rebalance. Um braço que não drenou no limite deixa `TIMEOUT` no `producer.txt`.
- R4. As funções novas que dão para testar sem broker (o cálculo da duração, a espera pelo `DRAINED` e o momento de ligar a segunda instância) ficam no `scenario-functions.sh` e são cobertas pelo `scenario-functions-test.sh`.

### Bateria

- R5. As 15 rodadas da D2, com `PROCESSING_COST=5ms`, em três pastas: `docs/results/drain-quatro-bracos-classic/`, `drain-quatro-bracos-kip848-heartbeat-5s/` e `drain-quatro-bracos-kip848-heartbeat-1s/`. As de heartbeat de 5 s rodam com o broker recriado por `KIP848_HEARTBEAT_MS=5000 docker compose up -d kafka`, que volta ao padrão do compose (1 s) no fim.

### Documentação

- R6. O README ganha a seção da bateria de drain com os quatro braços, com uma tabela para cada tabela da bateria antiga, menos a validação no lab: clássico, KIP-848 (5 s → 1 s) e rebalance. Cada uma traz, por braço, drain, estabilização, thread mais carregada e threads ociosas, e no rebalance as mensagens por instância. O texto explica o piso de cada braço (a partição mais cheia × 5 ms) e compara com o `balanced` da bateria antiga.
- R7. A tabela "Rodada com três braços" sai, como na D1.
- R8. O `README.en.md` acompanha as duas mudanças. O `docs/README.md` cita a bateria nova na árvore e no "Reproduzir", e o `results-summary.csv` não muda.

## Critérios de aceitação

- CA1. `MODE=drain` roda os quatro braços de ponta a ponta, com e sem a segunda instância, e grava os três arquivos na pasta nova. O modo contínuo continua igual. (R1–R3)
- CA2. As funções novas do script têm teste, que falhava antes da implementação. (R4)
- CA3. As 15 rodadas estão nas três pastas, sem `TIMEOUT`, e o broker termina com o heartbeat padrão do compose. (R5)
- CA4. O README e o `README.en.md` têm a bateria de drain com os quatro braços e não têm mais a tabela de três braços. O `docs/README.md` cita a bateria nova. (R6–R8)
- CA5. Com Docker disponível, `gradlew.bat clean check --rerun-tasks` passa sem nenhum teste pulado, e os testes em bash passam.

## Casos de erro

- `MODE` desconhecido, ou `EVENTS` que não divide por `PRELOAD_RATE`: o script sai com 1 antes de mexer nos tópicos, dizendo o valor aceito.
- Um braço não chega a `DRAINED` em 30 min: `TIMEOUT` no `producer.txt`, e o script segue para a coleta.
- O producer da pré-carga termina com erro: o script para antes de subir o consumer, mostrando o fim do log.

## Fora de escopo

- Refazer a validação no lab (D4).
- Trazer de volta o braço `balanced` (D5).
- Medir as requisições ao broker do `kafka-default-small-batch` na pré-carga.
- Mudar o `results-summary.csv` ou o `Comparativo.java`.

## Entrega

- Branch `drain-quatro-bracos`, criada a partir da `main`. Um commit por task, com autorização explícita e conferindo o stage antes. Push e PR só com autorização.
