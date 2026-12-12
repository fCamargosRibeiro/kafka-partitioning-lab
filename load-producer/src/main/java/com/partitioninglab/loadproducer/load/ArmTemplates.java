package com.partitioninglab.loadproducer.load;

import com.partitioninglab.serviceorder.api.ExperimentTopic;
import com.partitioninglab.serviceorder.api.PartitioningStrategy;
import com.partitioninglab.serviceorder.api.ServiceOrderEvent;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * Escolhe o template de cada braço: o round-robin usa um producer próprio, com o {@code RoundRobinPartitioner};
 * os outros dois usam o producer sem particionador configurado. Os templates vêm do {@link ArmTemplatesConfig}.
 */
@Component
class ArmTemplates {

    private final KafkaTemplate<String, ServiceOrderEvent> defaultTemplate;
    private final KafkaTemplate<String, ServiceOrderEvent> roundRobinTemplate;

    ArmTemplates(@Qualifier("defaultKafkaTemplate") KafkaTemplate<String, ServiceOrderEvent> defaultTemplate,
                 @Qualifier("roundRobinKafkaTemplate") KafkaTemplate<String, ServiceOrderEvent> roundRobinTemplate) {
        this.defaultTemplate = defaultTemplate;
        this.roundRobinTemplate = roundRobinTemplate;
    }

    KafkaTemplate<String, ServiceOrderEvent> templateFor(ExperimentTopic topic) {
        return topic.strategy() == PartitioningStrategy.ROUND_ROBIN ? roundRobinTemplate : defaultTemplate;
    }

    void flush() {
        defaultTemplate.flush();
        roundRobinTemplate.flush();
    }
}
