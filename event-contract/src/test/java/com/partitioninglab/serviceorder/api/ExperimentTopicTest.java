package com.partitioninglab.serviceorder.api;

import org.junit.jupiter.api.Test;

import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ExperimentTopicTest {

    @Test
    void dadoBracosConhecidos_quandoBuscarPeloBraco_deveRetornarOTopicoDeCadaUm() {
        // When
        Optional<ExperimentTopic> balanced = ExperimentTopic.findByArm("balanced");
        Optional<ExperimentTopic> byTypeStatus = ExperimentTopic.findByArm("by-type-status");

        // Then
        assertThat(balanced).contains(ExperimentTopic.BALANCED);
        assertThat(byTypeStatus).contains(ExperimentTopic.BY_TYPE_STATUS);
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
