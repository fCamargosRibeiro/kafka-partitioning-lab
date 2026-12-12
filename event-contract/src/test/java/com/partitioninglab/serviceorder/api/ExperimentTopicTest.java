package com.partitioninglab.serviceorder.api;

import org.junit.jupiter.api.Test;

import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ExperimentTopicTest {

    @Test
    void dadoBracosConhecidos_quandoBuscarPeloBraco_deveRetornarOTopicoDeCadaUm() {
        // When
        Optional<ExperimentTopic> roundRobin = ExperimentTopic.findByArm("round-robin");
        Optional<ExperimentTopic> byTypeStatus = ExperimentTopic.findByArm("by-type-status");
        Optional<ExperimentTopic> kafkaDefault = ExperimentTopic.findByArm("kafka-default");

        // Then
        assertThat(roundRobin).contains(ExperimentTopic.ROUND_ROBIN);
        assertThat(byTypeStatus).contains(ExperimentTopic.BY_TYPE_STATUS);
        assertThat(kafkaDefault).contains(ExperimentTopic.KAFKA_DEFAULT);
    }

    @Test
    void dadoBracoDesconhecido_quandoBuscarPeloBraco_deveRetornarVazio() {
        // When
        Optional<ExperimentTopic> topic = ExperimentTopic.findByArm("balance");

        // Then
        assertThat(topic).isEmpty();
    }

    @Test
    void dadoBracoDesconhecido_quandoConverterComFromArm_deveLancarIllegalArgumentException() {
        // When / Then
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () -> ExperimentTopic.fromArm("balance"));
        assertThat(error).hasMessage("Braço desconhecido: balance");
    }
}
