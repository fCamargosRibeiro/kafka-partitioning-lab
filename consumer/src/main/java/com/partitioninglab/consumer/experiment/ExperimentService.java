package com.partitioninglab.consumer.experiment;

import com.partitioninglab.consumer.experiment.api.ArmStatusResponse;
import com.partitioninglab.serviceorder.api.ExperimentTopic;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.List;

/** Liga os listeners de cada cenário e marca o início do drain no monitor. */
@Service
@Slf4j
@RequiredArgsConstructor
class ExperimentService {

    private final KafkaListenerEndpointRegistry listenerRegistry;
    private final DrainMonitor drainMonitor;

    List<ArmStatusResponse> start(List<ExperimentTopic> topics) {
        for (ExperimentTopic topic : topics) {
            MessageListenerContainer container = listenerRegistry.getListenerContainer(topic.arm());
            if (container == null || container.isRunning()) {
                continue;
            }
            drainMonitor.markStarted(topic, Instant.now());
            container.start();
            log.info("Listener {} iniciado", topic.arm());
        }
        return status();
    }

    List<ArmStatusResponse> status() {
        return drainMonitor.status();
    }
}
