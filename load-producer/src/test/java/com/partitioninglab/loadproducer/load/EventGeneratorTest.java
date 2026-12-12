package com.partitioninglab.loadproducer.load;

import com.partitioninglab.serviceorder.api.ServiceOrderEvent;
import com.partitioninglab.serviceorder.api.StatusType;
import org.junit.jupiter.api.Test;

import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

class EventGeneratorTest {

    @Test
    void dadoMesmaSemente_quandoGerarEventos_deveProduzirAMesmaSequencia() {
        // Given
        EventGenerator a = new EventGenerator(Distribution.UNIFORM, 7);
        EventGenerator b = new EventGenerator(Distribution.UNIFORM, 7);

        IntStream.range(0, 100).forEach(i -> {
            // When
            ServiceOrderEvent x = a.next();
            ServiceOrderEvent y = b.next();

            // Then
            assertThat(x.id()).isEqualTo(y.id());
            assertThat(x.serviceOrderType()).isEqualTo(y.serviceOrderType());
            assertThat(x.statusType()).isEqualTo(y.statusType());
        });
    }

    @Test
    void dadoDistribuicaoSkewed_quandoGerarEventos_deveConcentrarSessentaPorCentoEmOpen() {
        // Given
        EventGenerator generator = new EventGenerator(Distribution.SKEWED, 42);
        int total = 100_000;

        // When
        long open = IntStream.range(0, total).mapToObj(i -> generator.next())
                .filter(e -> e.statusType() == StatusType.OPEN).count();

        // Then
        assertThat((double) open / total).isCloseTo(0.60, within(0.01));
    }
}
