package com.partitioninglab.consumer.serviceorder;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.CooperativeStickyAssignor;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ServiceOrderPropertiesTest {

    @Test
    void dadoProtocoloClassic_quandoGerarConfigs_deveUsarCooperativeStickyAssignor() {
        // Given
        ServiceOrderProperties properties = new ServiceOrderProperties(10, Duration.ZERO, "classic");

        // When
        Map<String, Object> configs = properties.groupProtocolConfigs();

        // Then
        assertThat(configs).containsExactlyInAnyOrderEntriesOf(Map.of(
                ConsumerConfig.GROUP_PROTOCOL_CONFIG, "classic",
                ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG, CooperativeStickyAssignor.class.getName()));
    }

    @Test
    void dadoProtocoloConsumer_quandoGerarConfigs_deveDefinirSoOProtocoloSemAssignor() {
        // Given
        ServiceOrderProperties properties = new ServiceOrderProperties(10, Duration.ZERO, "consumer");

        // When
        Map<String, Object> configs = properties.groupProtocolConfigs();

        // Then
        assertThat(configs).containsExactlyEntriesOf(Map.of(ConsumerConfig.GROUP_PROTOCOL_CONFIG, "consumer"));
    }

    @Test
    void dadoProtocoloDesconhecido_quandoGerarConfigs_deveLancarIllegalArgumentException() {
        // Given
        ServiceOrderProperties properties = new ServiceOrderProperties(10, Duration.ZERO, "eager");

        // When / Then
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class, properties::groupProtocolConfigs);
        assertThat(error).hasMessageContaining("eager");
    }
}
