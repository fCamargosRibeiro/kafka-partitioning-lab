package com.partitioninglab.loadproducer.load;

import com.partitioninglab.serviceorder.api.ExperimentTopic;
import com.partitioninglab.serviceorder.api.Topics;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.CreateTopicsResult;
import org.apache.kafka.clients.admin.DeleteTopicsResult;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.ListTopicsResult;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.junit.jupiter.api.Test;
import org.mockito.invocation.InvocationOnMock;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.IntStream;

import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.RETURNS_DEFAULTS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * O AdminClient é um fake que simula o broker: tópicos existentes, a exclusão assíncrona
 * (o nome segue ocupado por algumas tentativas de criação) e partições que demoram a ganhar líder.
 */
class TopicResetterTest {

    private static final String ROUND_ROBIN = ExperimentTopic.ROUND_ROBIN.topicName();
    private static final String BY_TYPE_STATUS = ExperimentTopic.BY_TYPE_STATUS.topicName();
    private static final String KAFKA_DEFAULT = ExperimentTopic.KAFKA_DEFAULT.topicName();
    private static final String KAFKA_DEFAULT_SMALL_BATCH = ExperimentTopic.KAFKA_DEFAULT_SMALL_BATCH.topicName();
    private static final List<ExperimentTopic> ALL = List.of(ExperimentTopic.values());
    private static final Node LEADER = new Node(1, "localhost", 9092);

    private final Set<String> existingTopics = new HashSet<>();
    private final Map<String, Integer> createAttemptsWhileDeleting = new HashMap<>();
    private final List<String> describeAnswers = new ArrayList<>();
    private final AdminClient adminClient = mock(AdminClient.class, this::fakeAdmin);
    private final TopicResetter topicResetter = new TopicResetter(adminClient);

    @Test
    void givenOnlyOneExistingTopic_whenResetting_thenDeletesOnlyItAndRecreatesAll() throws Exception {
        // Given
        existingTopics.add(ROUND_ROBIN);

        // When
        topicResetter.reset(ALL);

        // Then
        verify(adminClient).deleteTopics(List.of(ROUND_ROBIN));
        verify(adminClient, times(1)).createTopics(argThat(creating(ROUND_ROBIN)));
        verify(adminClient, times(1)).createTopics(argThat(creating(BY_TYPE_STATUS)));
        verify(adminClient, times(1)).createTopics(argThat(creating(KAFKA_DEFAULT)));
        verify(adminClient, times(1)).createTopics(argThat(creating(KAFKA_DEFAULT_SMALL_BATCH)));
    }

    @Test
    void givenNoExistingTopic_whenResetting_thenCreatesWithoutDeleting() throws Exception {
        // When
        topicResetter.reset(ALL);

        // Then
        verify(adminClient, never()).deleteTopics(argThat((Collection<String> names) -> true));
        verify(adminClient, times(4)).createTopics(argThat((Collection<NewTopic> topics) -> true));
    }

    @Test
    void givenNameStillTakenByDeletion_whenResetting_thenRetriesCreationUntilItSucceeds() throws Exception {
        // Given
        existingTopics.add(ROUND_ROBIN);
        createAttemptsWhileDeleting.put(ROUND_ROBIN, 2);

        // When
        topicResetter.reset(List.of(ExperimentTopic.ROUND_ROBIN));

        // Then
        verify(adminClient, times(3)).createTopics(argThat(creating(ROUND_ROBIN)));
    }

    @Test
    void givenPartitionsWithoutLeaderYet_whenResetting_thenWaitsForAllToHaveLeader() throws Exception {
        // Given
        describeAnswers.addAll(List.of("unknown", "no-leader", "leader"));

        // When
        topicResetter.reset(ALL);

        // Then
        verify(adminClient, times(3)).describeTopics(List.of(ROUND_ROBIN, BY_TYPE_STATUS, KAFKA_DEFAULT, KAFKA_DEFAULT_SMALL_BATCH));
    }

    @Test
    void givenContextShuttingDown_whenDestroying_thenClosesClientWithShortTimeout() {
        // When
        topicResetter.closeAdminClient();

        // Then
        verify(adminClient).close(Duration.ofSeconds(2));
    }

    private static org.mockito.ArgumentMatcher<Collection<NewTopic>> creating(String name) {
        return topics -> topics.stream().anyMatch(topic -> topic.name().equals(name)
                && topic.numPartitions() == Topics.PARTITIONS);
    }

    private Object fakeAdmin(InvocationOnMock invocation) throws Throwable {
        return switch (invocation.getMethod().getName()) {
            case "listTopics" -> result(ListTopicsResult.class, "names", KafkaFuture.completedFuture(Set.copyOf(existingTopics)));
            case "deleteTopics" -> delete(invocation.getArgument(0));
            case "createTopics" -> create(invocation.getArgument(0));
            case "describeTopics" -> describe(invocation.getArgument(0));
            default -> RETURNS_DEFAULTS.answer(invocation);
        };
    }

    private DeleteTopicsResult delete(Collection<String> names) {
        existingTopics.removeAll(names);
        return result(DeleteTopicsResult.class, "all", KafkaFuture.completedFuture(null));
    }

    // Enquanto a exclusão não termina no broker, a criação falha com TopicExistsException
    private CreateTopicsResult create(Collection<NewTopic> topics) {
        String name = topics.iterator().next().name();
        int pending = createAttemptsWhileDeleting.getOrDefault(name, 0);
        if (pending > 0) {
            createAttemptsWhileDeleting.put(name, pending - 1);
            return result(CreateTopicsResult.class, "all", failed(new TopicExistsException(name)));
        }
        existingTopics.add(name);
        return result(CreateTopicsResult.class, "all", KafkaFuture.completedFuture(null));
    }

    private DescribeTopicsResult describe(Collection<String> names) {
        String answer = describeAnswers.isEmpty() ? "leader" : describeAnswers.removeFirst();
        if (answer.equals("unknown")) {
            return result(DescribeTopicsResult.class, "allTopicNames", failed(new UnknownTopicOrPartitionException("ainda não")));
        }
        Node leader = answer.equals("leader") ? LEADER : null;
        Map<String, TopicDescription> descriptions = new HashMap<>();
        names.forEach(name -> descriptions.put(name, new TopicDescription(name, false, partitions(leader))));
        return result(DescribeTopicsResult.class, "allTopicNames", KafkaFuture.completedFuture(descriptions));
    }

    private static List<TopicPartitionInfo> partitions(Node leader) {
        return IntStream.range(0, Topics.PARTITIONS)
                .mapToObj(partition -> new TopicPartitionInfo(partition, leader, List.of(), List.of()))
                .toList();
    }

    // Os construtores dos resultados não são públicos: o mock responde o método usado e o padrão no resto
    private static <T> T result(Class<T> type, String method, KafkaFuture<?> future) {
        return mock(type, invocation -> invocation.getMethod().getName().equals(method)
                ? future
                : RETURNS_DEFAULTS.answer(invocation));
    }

    private static <T> KafkaFuture<T> failed(Exception error) {
        KafkaFutureImpl<T> future = new KafkaFutureImpl<>();
        future.completeExceptionally(error);
        return future;
    }
}
