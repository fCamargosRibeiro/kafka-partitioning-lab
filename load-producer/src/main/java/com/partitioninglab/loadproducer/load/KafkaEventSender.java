package com.partitioninglab.loadproducer.load;

import com.partitioninglab.serviceorder.api.ExperimentTopic;
import com.partitioninglab.serviceorder.api.ServiceOrderEvent;
import com.partitioninglab.serviceorder.api.Topics;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.Arrays;
import java.util.EnumMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Envia pelo template do cenário e conta a partição no callback. Não guarda nada por envio: a memória não
 * cresce com a duração da rodada.
 */
@Component
@Slf4j
class KafkaEventSender implements EventSender {

    private final ArmTemplates armTemplates;
    private final Map<ExperimentTopic, PartitionHistogram> histograms = new EnumMap<>(ExperimentTopic.class);
    private final AtomicLong failedSends = new AtomicLong();

    KafkaEventSender(ArmTemplates armTemplates) {
        this.armTemplates = armTemplates;
        Arrays.stream(ExperimentTopic.values())
                .forEach(topic -> histograms.put(topic, new PartitionHistogram(Topics.PARTITIONS)));
    }

    @Override
    public void send(ExperimentTopic topic, ServiceOrderEvent event) {
        PartitionHistogram histogram = histograms.get(topic);
        armTemplates.templateFor(topic).send(topic.topicName(), topic.key(event), event)
                .whenComplete((result, error) -> {
                    if (error != null) {
                        countFailure(topic, error);
                        return;
                    }
                    histogram.record(result.getRecordMetadata().partition());
                });
    }

    /** Espera os envios em voo terminarem; depois disso, os histogramas estão completos. */
    void flush() {
        armTemplates.flush();
    }

    PartitionHistogram histogramOf(ExperimentTopic topic) {
        return histograms.get(topic);
    }

    long failedSends() {
        return failedSends.get();
    }

    // Só a primeira falha vai para o log com a causa; as outras entram na contagem do fim da rodada
    private void countFailure(ExperimentTopic topic, Throwable error) {
        if (failedSends.incrementAndGet() == 1) {
            log.error("Falha ao publicar em {}", topic.topicName(), error);
        }
    }
}
