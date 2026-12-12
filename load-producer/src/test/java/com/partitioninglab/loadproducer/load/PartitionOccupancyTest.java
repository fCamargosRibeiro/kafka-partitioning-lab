package com.partitioninglab.loadproducer.load;

import com.partitioninglab.serviceorder.api.ExperimentTopic;
import com.partitioninglab.serviceorder.api.ServiceOrderEvent;
import com.partitioninglab.serviceorder.api.ServiceOrderEventProvider;
import com.partitioninglab.serviceorder.api.Topics;
import com.partitioninglab.serviceorder.api.ServiceOrderType;
import com.partitioninglab.serviceorder.api.StatusType;
import org.apache.kafka.common.utils.Utils;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Calcula, sem broker, em quais partições cada chave cai. Usa a mesma conta do partitioner padrão do
 * producer para registros com chave: murmur2 dos bytes da chave, positivo, módulo o número de partições.
 */
class PartitionOccupancyTest {

    @Test
    void dadoChaveTipoStatus_quandoCalcularParticoes_deveOcuparNoMaximoTrintaParticoes() {
        // Given
        Set<Integer> partitions = new TreeSet<>();

        // When
        for (ServiceOrderType type : ServiceOrderType.values()) {
            for (StatusType status : StatusType.values()) {
                partitions.add(partitionOf(ExperimentTopic.BY_TYPE_STATUS, ServiceOrderEventProvider.withTypeAndStatus(type, status)));
            }
        }

        // Then
        assertThat(partitions.size()).isLessThanOrEqualTo(ServiceOrderType.values().length * StatusType.values().length);
    }

    @Test
    void dadoChaveIdDaOrdem_quandoCalcularParticoes_deveOcuparTodasAsParticoes() {
        // Given
        EventGenerator generator = new EventGenerator(Distribution.UNIFORM, 42);

        // When
        long used = IntStream.range(0, 10_000)
                .map(i -> partitionOf(ExperimentTopic.BALANCED, generator.next()))
                .distinct().count();

        // Then
        assertThat(used).isEqualTo(Topics.PARTITIONS);
    }

    private static int partitionOf(ExperimentTopic topic, ServiceOrderEvent event) {
        byte[] key = topic.key(event).getBytes(StandardCharsets.UTF_8);
        return Utils.toPositive(Utils.murmur2(key)) % Topics.PARTITIONS;
    }
}
