# Erro de método: consumers fantasmas

A primeira bateria de cenários encerrava o order-service com `kill`. No Windows, pelo Git Bash, isso termina o processo Java na hora, sem shutdown: os consumers não avisam o broker que saíram do group. Eles continuam como membros até o `session.timeout` (45 s), segurando partições, e a rodada seguinte mede essa espera como se fosse rebalance.

Dados: `results/v1-ghost-consumers/` (números contaminados, guardados como registro) e `logs/v1-ghost-consumers/` (só local).

## Os sinais

Nenhum log da primeira bateria tem linha de shutdown. Todos terminam na mensagem de drain:

```text
00:06:17.188 ... ExperimentService : Braço by-type-status drenou 100000 eventos em 59.298 s
(fim do arquivo)
```

No KIP-848, o group já estava em épocas altas logo na primeira entrada de uma rodada nova, porque carregava os membros das rodadas anteriores:

```text
Member rtZwrK--SFOHWSJeoY7CCA with epoch 191 transitioned from JOINING to RECONCILING
```

## A conta que fecha

Protocolo clássico, cenário `balanced`:

| Rodada | Intervalo desde o fim da rodada anterior | Último join do group após o start | 50 threads, rodada limpa |
|---|---|---|---|
| 10 threads, enviesada | longo (sem fantasmas) | +0 s | |
| 50 threads, uniforme | 24 s | **+24 s** | 0,8 s |
| 50 threads, enviesada | 16 s | **+29 s** | 0,8 s |

O kill acontecia ~2–3 s depois da última linha do log, e os fantasmas expiravam 45 s após o kill. A conta dá ~24 s e ~32 s depois do start da rodada seguinte, o que bate com o medido. Com 70 s de intervalo, a rodada de rebalance não teve fantasmas.

Essa espera virou a conclusão "formar um group com 50 consumers custa 23 a 28 s", que estava errada. Com encerramento gracioso, o mesmo group estabiliza em menos de 1 s.

## A correção

- O order-service expõe `POST /actuator/shutdown`, que só funciona com `SHUTDOWN_ENDPOINT=unrestricted`. O script usa esse endpoint para encerrar a app de forma graciosa.
- Antes de cada rodada, o script espera os dois groups ficarem sem membros (`kafka-consumer-groups.sh --describe --members`) e registra a contagem em `producer.txt`.
- Todos os resultados de `results/classic`, `results/kip848-heartbeat-5s` e `results/kip848-heartbeat-1s` foram refeitos assim.
