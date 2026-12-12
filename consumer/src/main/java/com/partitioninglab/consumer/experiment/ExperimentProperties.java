package com.partitioninglab.consumer.experiment;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.CooperativeStickyAssignor;
import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;
import java.util.Map;

/**
 * @param concurrency    threads de consumer por braço (a anotação do listener lê a mesma propriedade)
 * @param processingCost custo simulado de cada mensagem, igual para todos os status
 * @param groupProtocol  {@code classic} ou {@code consumer} (KIP-848)
 */
@ConfigurationProperties("experiment.consumer")
public record ExperimentProperties(int concurrency, Duration processingCost, String groupProtocol) {

    /**
     * No protocolo clássico o cliente escolhe o assignor. No protocolo novo (KIP-848) quem atribui é o broker,
     * e o cliente recusa {@code partition.assignment.strategy} se ela estiver presente.
     */
    public Map<String, Object> groupProtocolConfigs() {
        return switch (groupProtocol) {
            case "classic" -> Map.of(
                    ConsumerConfig.GROUP_PROTOCOL_CONFIG, "classic",
                    ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG, CooperativeStickyAssignor.class.getName());
            case "consumer" -> Map.of(ConsumerConfig.GROUP_PROTOCOL_CONFIG, "consumer");
            default -> throw new IllegalArgumentException("experiment.consumer.group-protocol deve ser classic ou consumer: " + groupProtocol);
        };
    }
}
