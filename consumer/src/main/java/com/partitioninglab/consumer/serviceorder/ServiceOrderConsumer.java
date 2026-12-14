package com.partitioninglab.consumer.serviceorder;

import com.partitioninglab.serviceorder.api.ExperimentTopic;
import com.partitioninglab.serviceorder.api.ServiceOrderEvent;
import com.partitioninglab.serviceorder.api.Topics;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Um listener por cenário, com a mesma configuração e o mesmo service. Todos sobem parados
 * ({@code autoStartup=false}) e só consomem depois do start; quem liga é o componente do experimento.
 */
@Component
@RequiredArgsConstructor
class ServiceOrderConsumer {

    static final String GROUP_PREFIX = "partitioning-lab.";

    private final ServiceOrderService service;

    @KafkaListener(id = "round-robin", groupId = GROUP_PREFIX + "round-robin", topics = Topics.ROUND_ROBIN,
            autoStartup = "false", concurrency = "${experiment.consumer.concurrency}")
    void onRoundRobin(ConsumerRecord<String, ServiceOrderEvent> record) {
        service.handle(ExperimentTopic.ROUND_ROBIN, record);
    }

    @KafkaListener(id = "by-type-status", groupId = GROUP_PREFIX + "by-type-status", topics = Topics.BY_TYPE_STATUS,
            autoStartup = "false", concurrency = "${experiment.consumer.concurrency}")
    void onByTypeStatus(ConsumerRecord<String, ServiceOrderEvent> record) {
        service.handle(ExperimentTopic.BY_TYPE_STATUS, record);
    }

    @KafkaListener(id = "kafka-default", groupId = GROUP_PREFIX + "kafka-default", topics = Topics.KAFKA_DEFAULT,
            autoStartup = "false", concurrency = "${experiment.consumer.concurrency}")
    void onKafkaDefault(ConsumerRecord<String, ServiceOrderEvent> record) {
        service.handle(ExperimentTopic.KAFKA_DEFAULT, record);
    }

    @KafkaListener(id = "kafka-default-small-batch", groupId = GROUP_PREFIX + "kafka-default-small-batch",
            topics = Topics.KAFKA_DEFAULT_SMALL_BATCH,
            autoStartup = "false", concurrency = "${experiment.consumer.concurrency}")
    void onKafkaDefaultSmallBatch(ConsumerRecord<String, ServiceOrderEvent> record) {
        service.handle(ExperimentTopic.KAFKA_DEFAULT_SMALL_BATCH, record);
    }

    static String groupId(ExperimentTopic topic) {
        return GROUP_PREFIX + topic.arm();
    }
}
