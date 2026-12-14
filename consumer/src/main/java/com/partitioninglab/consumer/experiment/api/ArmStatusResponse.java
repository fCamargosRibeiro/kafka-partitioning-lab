package com.partitioninglab.consumer.experiment.api;

import java.time.Instant;

/**
 * Situação de um cenário do experimento, como o {@code GET /experiment/status} devolve.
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
 * @param latencyP50Ms             P50 da latência (timestamp do Kafka até o fim do processamento) desde o start;
 *                                 nulo antes do primeiro evento processado, como os outros percentis e o máximo
 * @param latencyP95Ms             P95 da latência desde o start, com erro relativo de até 1%
 * @param latencyP99Ms             P99 da latência desde o start, com erro relativo de até 1%
 * @param latencyMaxMs             maior latência desde o start, exata
 * @param maxPartitionLagPeak      maior {@code maxPartitionLag} visto desde o start: a maior fila de uma partição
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
                                long processed,
                                Double latencyP50Ms,
                                Double latencyP95Ms,
                                Double latencyP99Ms,
                                Double latencyMaxMs,
                                long maxPartitionLagPeak) {
}
