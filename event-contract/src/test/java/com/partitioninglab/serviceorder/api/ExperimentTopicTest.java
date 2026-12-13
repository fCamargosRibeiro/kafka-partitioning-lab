package com.partitioninglab.serviceorder.api;

import org.junit.jupiter.api.Test;

import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ExperimentTopicTest {

    @Test
    void givenKnownArms_whenLookingUpByArm_thenReturnsEachTopic() {
        // When
        Optional<ExperimentTopic> roundRobin = ExperimentTopic.findByArm("round-robin");
        Optional<ExperimentTopic> byTypeStatus = ExperimentTopic.findByArm("by-type-status");
        Optional<ExperimentTopic> kafkaDefault = ExperimentTopic.findByArm("kafka-default");
        Optional<ExperimentTopic> kafkaDefaultSmallBatch = ExperimentTopic.findByArm("kafka-default-small-batch");

        // Then
        assertThat(roundRobin).contains(ExperimentTopic.ROUND_ROBIN);
        assertThat(byTypeStatus).contains(ExperimentTopic.BY_TYPE_STATUS);
        assertThat(kafkaDefault).contains(ExperimentTopic.KAFKA_DEFAULT);
        assertThat(kafkaDefaultSmallBatch).contains(ExperimentTopic.KAFKA_DEFAULT_SMALL_BATCH);
    }

    @Test
    void givenUnknownArm_whenLookingUpByArm_thenReturnsEmpty() {
        // When
        Optional<ExperimentTopic> topic = ExperimentTopic.findByArm("balance");

        // Then
        assertThat(topic).isEmpty();
    }

    @Test
    void givenUnknownArm_whenConvertingWithFromArm_thenThrowsIllegalArgumentException() {
        // When / Then
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () -> ExperimentTopic.fromArm("balance"));
        assertThat(error).hasMessage("Braço desconhecido: balance");
    }

    @Test
    void givenSmallBatchArm_whenReadingTopic_thenHasOwnTopicNullKeyAndSmallBatchStrategy() {
        // Given
        ExperimentTopic topic = ExperimentTopic.KAFKA_DEFAULT_SMALL_BATCH;

        // When / Then
        assertThat(topic.topicName()).isEqualTo("service-orders.kafka-default-small-batch");
        assertThat(topic.strategy()).isEqualTo(PartitioningStrategy.CLIENT_DEFAULT_SMALL_BATCH);
        assertThat(topic.key(null)).isNull();
    }
}
