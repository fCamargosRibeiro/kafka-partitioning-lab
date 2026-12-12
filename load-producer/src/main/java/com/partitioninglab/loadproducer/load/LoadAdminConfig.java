package com.partitioninglab.loadproducer.load;

import org.apache.kafka.clients.admin.AdminClient;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaAdmin;

@Configuration
class LoadAdminConfig {

    // Cliente do reset de tópicos. Sem o close inferido pelo Spring: o TopicResetter fecha, com timeout curto
    @Bean(destroyMethod = "")
    AdminClient topicResetAdminClient(KafkaAdmin kafkaAdmin) {
        return AdminClient.create(kafkaAdmin.getConfigurationProperties());
    }
}
