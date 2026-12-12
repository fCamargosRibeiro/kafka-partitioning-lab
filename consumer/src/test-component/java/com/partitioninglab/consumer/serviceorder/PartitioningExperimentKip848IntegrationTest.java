package com.partitioninglab.consumer.serviceorder;

import org.springframework.test.context.TestPropertySource;

/** O mesmo teste com o protocolo de consumer group do KIP-848 (atribuição feita pelo broker). */
@TestPropertySource(properties = "experiment.consumer.group-protocol=consumer")
class PartitioningExperimentKip848IntegrationTest extends PartitioningExperimentIntegrationTest {
}
