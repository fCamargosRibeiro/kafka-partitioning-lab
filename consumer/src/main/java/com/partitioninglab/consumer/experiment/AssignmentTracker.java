package com.partitioninglab.consumer.experiment;

import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.common.TopicPartition;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.Collection;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Guarda, por tópico, o instante da última mudança de atribuição de partições nesta instância.
 * Depois do drain, a diferença entre esse instante e o start é o tempo que o group levou para estabilizar.
 */
@Component
class AssignmentTracker implements ConsumerRebalanceListener {

    private final Map<String, Instant> lastChange = new ConcurrentHashMap<>();

    @Override
    public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
        record(partitions);
    }

    @Override
    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
        record(partitions);
    }

    @Override
    public void onPartitionsLost(Collection<TopicPartition> partitions) {
        record(partitions);
    }

    // No rebalance cooperativo o callback também é chamado com coleções vazias; essas não mudam nada
    private void record(Collection<TopicPartition> partitions) {
        Instant now = Instant.now();
        partitions.forEach(tp -> lastChange.put(tp.topic(), now));
    }

    Optional<Instant> lastChange(String topic) {
        return Optional.ofNullable(lastChange.get(topic));
    }
}
