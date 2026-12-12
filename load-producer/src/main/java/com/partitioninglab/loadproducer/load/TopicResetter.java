package com.partitioninglab.loadproducer.load;

import com.partitioninglab.serviceorder.api.ExperimentTopic;
import com.partitioninglab.serviceorder.api.Topics;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutionException;

/** Apaga e recria os tópicos para cada rodada começar com as 100 partições vazias. */
@Component
@Slf4j
class TopicResetter {

    private final AdminClient admin;

    TopicResetter(AdminClient admin) {
        this.admin = admin;
    }

    // Timeout curto: com o broker fora do ar, o close padrão segura o shutdown por até 60 s
    @PreDestroy
    void closeAdminClient() {
        admin.close(Duration.ofSeconds(2));
    }

    void reset(List<ExperimentTopic> topics) throws Exception {
        List<String> names = topics.stream().map(ExperimentTopic::topicName).toList();
        Set<String> existing = admin.listTopics().names().get();
        List<String> toDelete = names.stream().filter(existing::contains).toList();
        if (!toDelete.isEmpty()) {
            log.info("Apagando tópicos {}", toDelete);
            admin.deleteTopics(toDelete).all().get();
        }
        for (String name : names) {
            createWhenDeleted(admin, name);
        }
        waitForLeaders(admin, names);
    }

    // Logo após a criação as partições ainda não têm líder; publicar antes disso gera NotLeaderOrFollower e retries
    private void waitForLeaders(AdminClient admin, List<String> names) throws Exception {
        for (int attempt = 1; attempt <= 60; attempt++) {
            if (allPartitionsHaveLeader(admin, names)) {
                log.info("Todas as partições têm líder");
                return;
            }
            Thread.sleep(500);
        }
        throw new IllegalStateException("Partições sem líder após 30 s: " + names);
    }

    private boolean allPartitionsHaveLeader(AdminClient admin, List<String> names) throws Exception {
        try {
            return admin.describeTopics(names).allTopicNames().get().values().stream()
                    .flatMap(description -> description.partitions().stream())
                    .allMatch(partition -> partition.leader() != null && !partition.leader().isEmpty());
        } catch (ExecutionException e) {
            // O tópico recém-criado pode ainda não constar nos metadados do broker
            if (e.getCause() instanceof UnknownTopicOrPartitionException) {
                return false;
            }
            throw e;
        }
    }

    // A exclusão é assíncrona no broker: tenta criar até o nome ficar livre
    private void createWhenDeleted(AdminClient admin, String name) throws Exception {
        NewTopic topic = new NewTopic(name, Topics.PARTITIONS, Topics.REPLICATION_FACTOR);
        for (int attempt = 1; ; attempt++) {
            try {
                admin.createTopics(List.of(topic)).all().get();
                log.info("Tópico {} criado com {} partições", name, Topics.PARTITIONS);
                return;
            } catch (ExecutionException e) {
                if (!(e.getCause() instanceof TopicExistsException) || attempt == 60) {
                    throw e;
                }
                Thread.sleep(500);
            }
        }
    }
}
