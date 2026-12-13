package com.partitioninglab.loadproducer.load;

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

    private static LoadProperties propertiesWith(int rate, Duration duration) {
        return new LoadProperties(rate, duration, Distribution.UNIFORM, "all", true, 42);
    }
}
