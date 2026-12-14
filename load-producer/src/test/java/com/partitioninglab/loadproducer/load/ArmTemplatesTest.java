package com.partitioninglab.loadproducer.load;

import com.partitioninglab.serviceorder.api.ExperimentTopic;
import com.partitioninglab.serviceorder.api.ServiceOrderEvent;
import com.partitioninglab.serviceorder.api.Topics;
import org.apache.kafka.clients.producer.Partitioner;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.RoundRobinPartitioner;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

class ArmTemplatesTest {

    private final ProducerFactory<String, ServiceOrderEvent> producerFactory = new DefaultKafkaProducerFactory<>(Map.of(
            ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092",
            ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
            ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JacksonJsonSerializer.class));
    private final ArmTemplatesConfig config = new ArmTemplatesConfig();
    private final ArmTemplates armTemplates = new ArmTemplates(
            config.defaultKafkaTemplate(producerFactory), config.roundRobinKafkaTemplate(producerFactory),
            config.smallBatchKafkaTemplate(producerFactory));

    @Test
    void givenRoundRobinArm_whenGettingTemplate_thenConfiguresRoundRobinPartitioner() {
        // Given
        ExperimentTopic topic = ExperimentTopic.ROUND_ROBIN;

        // When
        Map<String, Object> config = producerConfigOf(topic);

        // Then
        assertThat(config).containsEntry(ProducerConfig.PARTITIONER_CLASS_CONFIG, RoundRobinPartitioner.class);
    }

    @Test
    void givenKafkaDefaultAndByTypeStatusArms_whenGettingTemplate_thenUsesProducerWithoutPartitioner() {
        // Given / When
        Map<String, Object> kafkaDefault = producerConfigOf(ExperimentTopic.KAFKA_DEFAULT);
        Map<String, Object> byTypeStatus = producerConfigOf(ExperimentTopic.BY_TYPE_STATUS);

        // Then
        assertThat(kafkaDefault).doesNotContainKey(ProducerConfig.PARTITIONER_CLASS_CONFIG);
        assertThat(byTypeStatus).doesNotContainKey(ProducerConfig.PARTITIONER_CLASS_CONFIG);
    }

    @Test
    void givenSmallBatchArm_whenGettingTemplate_thenUsesOneKilobyteBatchWithoutPartitioner() {
        // Given
        ExperimentTopic topic = ExperimentTopic.KAFKA_DEFAULT_SMALL_BATCH;

        // When
        Map<String, Object> config = producerConfigOf(topic);

        // Then
        assertThat(config).containsEntry(ProducerConfig.BATCH_SIZE_CONFIG, 1024)
                .doesNotContainKey(ProducerConfig.PARTITIONER_CLASS_CONFIG);
    }

    // R21: o lote menor vale só para o cenário novo
    @Test
    void givenOtherArms_whenGettingTemplate_thenKeepDefaultBatchSize() {
        // Given / When / Then
        for (ExperimentTopic topic : List.of(ExperimentTopic.ROUND_ROBIN, ExperimentTopic.BY_TYPE_STATUS, ExperimentTopic.KAFKA_DEFAULT)) {
            assertThat(producerConfigOf(topic)).as(topic.arm()).doesNotContainKey(ProducerConfig.BATCH_SIZE_CONFIG);
        }
    }

    @Test
    void givenRoundRobinPartitioner_whenPartitioningTenThousandEventsOverHundredPartitions_thenPutsHundredInEach() throws Exception {
        // Given
        Class<?> partitionerClass = (Class<?>) producerConfigOf(ExperimentTopic.ROUND_ROBIN).get(ProducerConfig.PARTITIONER_CLASS_CONFIG);
        Partitioner partitioner = (Partitioner) partitionerClass.getDeclaredConstructor().newInstance();
        Cluster cluster = clusterWithPartitions(Topics.ROUND_ROBIN, Topics.PARTITIONS);
        PartitionHistogram histogram = new PartitionHistogram(Topics.PARTITIONS);

        // When
        for (int i = 0; i < 10_000; i++) {
            histogram.record(partitioner.partition(Topics.ROUND_ROBIN, null, null, null, null, cluster));
        }

        // Then
        assertThat(histogram.snapshot()).hasSize(100).containsOnly(100L);
    }

    private static Cluster clusterWithPartitions(String topic, int partitions) {
        Node leader = new Node(0, "localhost", 9092);
        List<PartitionInfo> partitionInfos = IntStream.range(0, partitions)
                .mapToObj(partition -> new PartitionInfo(topic, partition, leader, new Node[]{leader}, new Node[]{leader}))
                .toList();
        return new Cluster("cluster", List.of(leader), partitionInfos, Set.of(), Set.of());
    }

    private Map<String, Object> producerConfigOf(ExperimentTopic topic) {
        return armTemplates.templateFor(topic).getProducerFactory().getConfigurationProperties();
    }
}
