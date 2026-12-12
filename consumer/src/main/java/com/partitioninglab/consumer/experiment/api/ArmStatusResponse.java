package com.partitioninglab.consumer.experiment.api;

import java.time.Instant;

/**
 * Situação de um braço do experimento, como o {@code GET /experiment/status} devolve.
 * Os campos {@code Double} ficam nulos enquanto o valor não existe: faz parte do contrato JSON.
 *
 * @param groupProtocol            {@code classic} ou {@code consumer} (KIP-848)
 * @param state                    IDLE (listener parado), RUNNING (drenando) ou DRAINED (lag zerou)
 * @param drainSeconds             do start até o lag zerar; nulo enquanto não terminar
 * @param assignmentSettledSeconds do start até a última mudança de atribuição de partições nesta instância
 * @param stableDrainSeconds       drain menos o tempo de estabilização: o drain com o group já formado
 * @param totalEvents              mensagens no tópico (soma dos offsets de fim)
 * @param emptyPartitions          partições que não receberam nenhuma mensagem
 * @param maxPartitionLag          maior lag entre as partições, na última leitura
 */
public record ArmStatusResponse(String group,
                                String topic,
                                String groupProtocol,
                                String state,
                                Instant startedAt,
                                Double drainSeconds,
                                Double assignmentSettledSeconds,
                                Double stableDrainSeconds,
                                long totalLag,
                                long totalEvents,
                                int emptyPartitions,
                                long maxPartitionLag,
                                long processed) {
}
