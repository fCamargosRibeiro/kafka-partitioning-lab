package com.partitioninglab.consumer.experiment;

import com.partitioninglab.serviceorder.api.ExperimentTopic;
import com.partitioninglab.serviceorder.api.Topics;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ContainerCustomizer;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.scheduling.annotation.EnableScheduling;

import java.time.Duration;

@Configuration
@EnableScheduling
class KafkaExperimentConfig {

    // Mesmo número de partições e mesma configuração nos dois tópicos
    @Bean
    public KafkaAdmin.NewTopics experimentTopics() {
        return new KafkaAdmin.NewTopics(
                new NewTopic(ExperimentTopic.BALANCED.topicName(), Topics.PARTITIONS, Topics.REPLICATION_FACTOR),
                new NewTopic(ExperimentTopic.BY_TYPE_STATUS.topicName(), Topics.PARTITIONS, Topics.REPLICATION_FACTOR));
    }

    @Bean
    public ContainerCustomizer<Object, Object, ConcurrentMessageListenerContainer<Object, Object>> assignmentTracking(
            AssignmentTracker tracker) {
        return container -> container.getContainerProperties().setConsumerRebalanceListener(tracker);
    }

    // Cliente do monitor de drain. Sem o close inferido pelo Spring: quem fecha é o bean abaixo, com timeout curto
    @Bean(destroyMethod = "")
    AdminClient drainAdminClient(KafkaAdmin kafkaAdmin) {
        return AdminClient.create(kafkaAdmin.getConfigurationProperties());
    }

    // Timeout curto: com o broker fora do ar, o close padrão segura o shutdown por até 60 s
    @Bean
    DisposableBean drainAdminClientShutdown(AdminClient drainAdminClient) {
        return () -> drainAdminClient.close(Duration.ofSeconds(2));
    }
}
