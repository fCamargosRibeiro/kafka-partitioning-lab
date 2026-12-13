package com.partitioninglab.consumer.serviceorder;

import com.partitioninglab.consumer.serviceorder.api.LatencySnapshot;
import com.partitioninglab.consumer.serviceorder.api.ServiceOrderComponent;
import com.partitioninglab.serviceorder.api.ExperimentTopic;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

import java.util.Optional;

@Component
@RequiredArgsConstructor
class ServiceOrderComponentImpl implements ServiceOrderComponent {

    private final ServiceOrderMetrics metrics;
    private final ServiceOrderProperties properties;

    @Override
    public long processedCount(ExperimentTopic topic) {
        return metrics.processedCount(topic);
    }

    @Override
    public Optional<LatencySnapshot> latency(ExperimentTopic topic) {
        return metrics.latency(topic);
    }

    @Override
    public void resetLatency(ExperimentTopic topic) {
        metrics.resetLatency(topic);
    }

    @Override
    public String groupId(ExperimentTopic topic) {
        return ServiceOrderConsumer.groupId(topic);
    }

    @Override
    public String groupProtocol() {
        return properties.groupProtocol();
    }
}
