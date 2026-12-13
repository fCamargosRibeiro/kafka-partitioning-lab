# Tasks: bateria de drain com os quatro braços

Spec: [spec.md](spec.md). Cada task começa pelo teste que falha, recebe a menor mudança que o faz passar e vira um commit na branch `drain-quatro-bracos`, com autorização explícita e conferindo o stage antes.

## T1. Funções do modo drain

Regras: R2, R4. Critério: CA2.

- [x] Teste (vermelho): `preload_seconds` (duração da pré-carga, recusando divisão inexata, taxa zero e texto), `all_drained` (todos os braços em `DRAINED`) e `wait_drain` (termina no drain, liga a segunda instância uma vez no instante pedido, grava `TIMEOUT` no limite e quando o consumer para de responder). Falharam por as funções não existirem.
- [x] Implementação no `scenario-functions.sh`; o `scenario-functions-test.sh` passa inteiro.

## T2. Modo drain no script

Regras: R1, R1a, R2, R3. Critério: CA1.

- [x] `MODE=drain` no `run-scenario.sh`: pré-carga com `--rate=PRELOAD_RATE --duration=EVENTS/PRELOAD_RATE` com o consumer parado, start com `group=all`, `wait_drain` até 30 min, `status.json` e `threads.txt` das instâncias que rodaram. O terceiro argumento liga a segunda instância (`start_second_instance`), e o `cleanup` encerra as duas de forma graciosa (`stop_app`). O modo contínuo continua igual; a coleta do `threads.txt` passou a usar a mesma função (`collect_threads`). `MODE` inválido, `EVENTS` que não divide por `PRELOAD_RATE`, terceiro argumento no contínuo ou não numérico no drain saem com 1 antes de mexer nos tópicos.
- [x] Fumaça, em pasta descartável e apagada depois: 10 threads, `uniform`, 10 mil eventos, os quatro braços `DRAINED` em 6–10 s; com rebalance (20 mil eventos, segunda instância pedida em t+5 s e ligada em t+9 s), os quatro `DRAINED` e 40 threads em cada instância no `threads.txt`. Nenhuma app ficou no ar.

## T3. Bateria clássica

Regras: R5. Critério: CA3.

- [x] 10 e 50 threads × `uniform` e `skewed`, e o rebalance (segunda instância pedida em t+20 s, ligada em t+25 s), em `docs/results/drain-quatro-bracos-classic/`, sem `TIMEOUT`. Round-robin no piso (53,6 / 53,2 / 12,4 / 12,2 s), igual ao `balanced` antigo; `by-type-status` repetiu os números antigos (88,7 s e 16.812 mensagens na thread mais carregada com 10 threads uniforme).

## T4. Bateria KIP-848 com heartbeat de 1 s

Regras: R5. Critério: CA3.

- [x] Os cinco cenários com o broker no padrão do compose, em `docs/results/drain-quatro-bracos-kip848-heartbeat-1s/`, sem `TIMEOUT`. Estabilização de ~3–9 s.

## T5. Bateria KIP-848 com heartbeat de 5 s

Regras: R5. Critério: CA3.

- [x] Os cinco cenários com `KIP848_HEARTBEAT_MS=5000`, em `docs/results/drain-quatro-bracos-kip848-heartbeat-5s/`, sem `TIMEOUT`. Estabilização de ~6–18 s. A primeira tentativa não rodou: o roteiro da bateria não definia `MSYS_NO_PATHCONV=1`, e o Git Bash converteu o caminho do `docker exec` que conferia o broker; com a variável, rodou inteira. O broker voltou ao padrão do compose (heartbeat de 1 s, conferido no `env` do container).

## T6. README, README.en e docs

Regras: R6, R7, R8. Critério: CA4.

- [x] Seção "Resultado: drain com pré-carga" nos dois READMEs: clássico (drain com estabilização, e thread mais carregada com threads ociosas), KIP-848 (drain e estabilização, 5 s → 1 s, e a thread mais carregada do `by-type-status`) e rebalance (sem e com a segunda instância, mensagens por instância), com o texto conferido contra as tabelas. A tabela de três braços da rodada contínua virou um parágrafo com link. "Como rodar" documenta `MODE`, `EVENTS`, `PRELOAD_RATE` e o terceiro argumento do drain. O `docs/README.md` tem as três baterias novas na árvore e os comandos do drain no "Reproduzir". As duas versões têm 12 seções, 82 linhas de tabela e as mesmas âncoras.

## Fechamento

Critério: CA5.

- [x] `gradlew.bat clean check --rerun-tasks` com Docker: 82 testes, 0 falhas, 0 pulados. `scenario-functions-test.sh` e `comparativo-test.sh` passam.
