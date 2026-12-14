package com.partitioninglab.consumer.experiment;

import com.partitioninglab.serviceorder.api.ExperimentTopic;
import com.partitioninglab.serviceorder.api.Topics;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ContainerCustomizer;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.scheduling.annotation.EnableScheduling;

import java.util.Arrays;

@Configuration
@EnableScheduling
class KafkaExperimentConfig {

    // Mesmo número de partições e mesma configuração em todos os tópicos; um cenário novo entra sem mexer aqui
    @Bean
    public KafkaAdmin.NewTopics experimentTopics() {
        return new KafkaAdmin.NewTopics(Arrays.stream(ExperimentTopic.values())
                .map(topic -> new NewTopic(topic.topicName(), Topics.PARTITIONS, Topics.REPLICATION_FACTOR))
                .toArray(NewTopic[]::new));
    }

    @Bean
    public ContainerCustomizer<Object, Object, ConcurrentMessageListenerContainer<Object, Object>> assignmentTracking(
            AssignmentTracker tracker) {
        return container -> container.getContainerProperties().setConsumerRebalanceListener(tracker);
    }

    // Cliente do monitor de drain. Sem o close inferido pelo Spring: o DrainMonitor fecha, com timeout curto
    @Bean(destroyMethod = "")
    AdminClient drainAdminClient(KafkaAdmin kafkaAdmin) {
        return AdminClient.create(kafkaAdmin.getConfigurationProperties());
    }
}
