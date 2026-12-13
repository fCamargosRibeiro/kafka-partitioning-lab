package com.partitioninglab.consumer.serviceorder;

import com.partitioninglab.serviceorder.api.ServiceOrderEvent;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.MockMvc;

/** O mesmo teste com o protocolo de consumer group do KIP-848 (atribuição feita pelo broker). */
@TestPropertySource(properties = "experiment.consumer.group-protocol=consumer")
class PartitioningExperimentKip848IntegrationTest extends PartitioningExperimentIntegrationTest {

    PartitioningExperimentKip848IntegrationTest(KafkaTemplate<String, ServiceOrderEvent> kafkaTemplate, MockMvc mockMvc,
                                                MeterRegistry meterRegistry) {
        super(kafkaTemplate, mockMvc, meterRegistry);
    }
}
