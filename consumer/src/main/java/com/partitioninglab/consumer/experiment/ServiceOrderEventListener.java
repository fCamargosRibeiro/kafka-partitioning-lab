package com.partitioninglab.consumer.experiment;

import com.partitioninglab.serviceorder.api.ExperimentTopic;
import com.partitioninglab.serviceorder.api.ServiceOrderEvent;
import com.partitioninglab.serviceorder.api.Topics;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Um listener por braço, com a mesma configuração e o mesmo handler. Os dois sobem parados
 * ({@code autoStartup=false}) para a pré-carga acontecer antes; quem liga é o {@link ExperimentService}.
 */
@Component
@RequiredArgsConstructor
public class ServiceOrderEventListener {

    public static final String GROUP_PREFIX = "partitioning-lab.";

    private final ServiceOrderEventHandler handler;

    @KafkaListener(id = "balanced", groupId = GROUP_PREFIX + "balanced", topics = Topics.BALANCED,
            autoStartup = "false", concurrency = "${experiment.consumer.concurrency}")
    public void onBalanced(ConsumerRecord<String, ServiceOrderEvent> record) {
        handler.handle(ExperimentTopic.BALANCED, record);
    }

    @KafkaListener(id = "by-type-status", groupId = GROUP_PREFIX + "by-type-status", topics = Topics.BY_TYPE_STATUS,
            autoStartup = "false", concurrency = "${experiment.consumer.concurrency}")
    public void onByTypeStatus(ConsumerRecord<String, ServiceOrderEvent> record) {
        handler.handle(ExperimentTopic.BY_TYPE_STATUS, record);
    }

    public static String groupId(ExperimentTopic topic) {
        return GROUP_PREFIX + topic.arm();
    }
}
