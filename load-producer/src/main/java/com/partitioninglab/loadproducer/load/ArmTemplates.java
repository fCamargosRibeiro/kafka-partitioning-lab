package com.partitioninglab.loadproducer.load;

import com.partitioninglab.serviceorder.api.ExperimentTopic;
import com.partitioninglab.serviceorder.api.ServiceOrderEvent;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * Escolhe o template de cada cenário: o round-robin usa um producer próprio, com o {@code RoundRobinPartitioner};
 * o kafka-default-small-batch usa outro, com lotes de 1 KB; os outros dois usam o producer sem particionador
 * configurado. Os templates vêm do {@link ArmTemplatesConfig}.
 */
@Component
class ArmTemplates {

    private final KafkaTemplate<String, ServiceOrderEvent> defaultTemplate;
    private final KafkaTemplate<String, ServiceOrderEvent> roundRobinTemplate;
    private final KafkaTemplate<String, ServiceOrderEvent> smallBatchTemplate;

    ArmTemplates(@Qualifier("defaultKafkaTemplate") KafkaTemplate<String, ServiceOrderEvent> defaultTemplate,
                 @Qualifier("roundRobinKafkaTemplate") KafkaTemplate<String, ServiceOrderEvent> roundRobinTemplate,
                 @Qualifier("smallBatchKafkaTemplate") KafkaTemplate<String, ServiceOrderEvent> smallBatchTemplate) {
        this.defaultTemplate = defaultTemplate;
        this.roundRobinTemplate = roundRobinTemplate;
        this.smallBatchTemplate = smallBatchTemplate;
    }

    KafkaTemplate<String, ServiceOrderEvent> templateFor(ExperimentTopic topic) {
        return switch (topic.strategy()) {
            case ROUND_ROBIN -> roundRobinTemplate;
            case CLIENT_DEFAULT_SMALL_BATCH -> smallBatchTemplate;
            case KEY_HASH, CLIENT_DEFAULT -> defaultTemplate;
        };
    }

    void flush() {
        defaultTemplate.flush();
        roundRobinTemplate.flush();
        smallBatchTemplate.flush();
    }
}
