package com.partitioninglab.loadproducer.load;

import com.partitioninglab.serviceorder.api.ExperimentTopic;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

class LoadPropertiesTest {

    @Test
    void givenZeroRate_whenCreatingProperties_thenFailsStatingAcceptedValue() {
        // Given / When
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                () -> propertiesWith(0, Duration.ofMinutes(10)));

        // Then
        assertThat(error).hasMessage("--rate deve ser maior que zero (eventos por segundo em cada tópico): 0");
    }

    @Test
    void givenNegativeRate_whenCreatingProperties_thenFails() {
        // Given / When / Then
        assertThrows(IllegalArgumentException.class, () -> propertiesWith(-5, Duration.ofMinutes(10)));
    }

    @Test
    void givenNegativeDuration_whenCreatingProperties_thenFailsStatingAcceptedValue() {
        // Given / When
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                () -> propertiesWith(100, Duration.ofSeconds(-1)));

        // Then
        assertThat(error).hasMessage("--duration não pode ser negativa (0s só recria os tópicos): PT-1S");
    }

    @Test
    void givenEmptyDuration_whenCreatingProperties_thenFailsStatingAcceptedValue() {
        // Given: --duration= (vazio) chega ao construtor como null
        // When
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                () -> propertiesWith(100, null));

        // Then
        assertThat(error).hasMessage("--duration é obrigatória (por exemplo 10m; 0s só recria os tópicos)");
    }

    @Test
    void givenZeroDuration_whenCreatingProperties_thenAcceptsIt() {
        // Given / When
        LoadProperties properties = propertiesWith(1, Duration.ZERO);

        // Then
        assertThat(properties.duration()).isZero();
    }

    // lotes-menores-e-readme-ingles R4: o --target aceita o cenário novo, e o all inclui os quatro
    @Test
    void givenSmallBatchTarget_whenResolvingTopics_thenReturnsOnlyThatArm() {
        // Given
        LoadProperties properties = propertiesWithTarget("kafka-default-small-batch");

        // When / Then
        assertThat(properties.targetTopics()).containsExactly(ExperimentTopic.KAFKA_DEFAULT_SMALL_BATCH);
    }

    @Test
    void givenAllTarget_whenResolvingTopics_thenReturnsTheFourArms() {
        // Given
        LoadProperties properties = propertiesWithTarget("all");

        // When / Then
        assertThat(properties.targetTopics()).containsExactly(ExperimentTopic.ROUND_ROBIN, ExperimentTopic.BY_TYPE_STATUS,
                ExperimentTopic.KAFKA_DEFAULT, ExperimentTopic.KAFKA_DEFAULT_SMALL_BATCH);
    }

    @Test
    void givenUnknownTarget_whenResolvingTopics_thenFailsNamingIt() {
        // Given
        LoadProperties properties = propertiesWithTarget("balanced");

        // When / Then
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class, properties::targetTopics);
        assertThat(error).hasMessage("Braço desconhecido: balanced");
    }

    private static LoadProperties propertiesWithTarget(String target) {
        return new LoadProperties(1, Duration.ofSeconds(1), Distribution.UNIFORM, target, true, 42);
    }

    private static LoadProperties propertiesWith(int rate, Duration duration) {
        return new LoadProperties(rate, duration, Distribution.UNIFORM, "all", true, 42);
    }
}
