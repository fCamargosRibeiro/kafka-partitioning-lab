package com.partitioninglab.loadproducer.load;

import com.partitioninglab.serviceorder.api.ExperimentTopic;
import com.partitioninglab.serviceorder.api.ServiceOrderEvent;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class PacedPublisherTest {

    private static final long START = 5_000_000_000L;
    private static final long TENTH_OF_SECOND = 100_000_000L;

    private final FakeTicker ticker = new FakeTicker(START);
    private final RecordingSender sender = new RecordingSender(ticker);
    private final PacedPublisher publisher = new PacedPublisher(ticker, sender);

    @Test
    void dadoTaxaDezPorSegundoPorDoisSegundos_quandoPublicar_deveEnviarVinteEventosPorTopicoNosInstantesAgendados() throws Exception {
        // Given
        List<ExperimentTopic> topics = List.of(ExperimentTopic.values());

        // When
        PublishSummary summary = publisher.publish(topics, new EventGenerator(Distribution.UNIFORM, 42), 10, Duration.ofSeconds(2));

        // Then
        assertThat(summary.eventsPerTopic()).isEqualTo(20);
        for (ExperimentTopic topic : topics) {
            assertThat(sender.sendsTo(topic)).extracting(Send::nanoTime).containsExactly(
                    START, START + TENTH_OF_SECOND, START + 2 * TENTH_OF_SECOND, START + 3 * TENTH_OF_SECOND,
                    START + 4 * TENTH_OF_SECOND, START + 5 * TENTH_OF_SECOND, START + 6 * TENTH_OF_SECOND,
                    START + 7 * TENTH_OF_SECOND, START + 8 * TENTH_OF_SECOND, START + 9 * TENTH_OF_SECOND,
                    START + 10 * TENTH_OF_SECOND, START + 11 * TENTH_OF_SECOND, START + 12 * TENTH_OF_SECOND,
                    START + 13 * TENTH_OF_SECOND, START + 14 * TENTH_OF_SECOND, START + 15 * TENTH_OF_SECOND,
                    START + 16 * TENTH_OF_SECOND, START + 17 * TENTH_OF_SECOND, START + 18 * TENTH_OF_SECOND,
                    START + 19 * TENTH_OF_SECOND);
        }
        assertThat(sender.sendsTo(ExperimentTopic.KAFKA_DEFAULT)).extracting(Send::event)
                .containsExactlyElementsOf(sender.sendsTo(ExperimentTopic.ROUND_ROBIN).stream().map(Send::event).toList())
                .containsExactlyElementsOf(sender.sendsTo(ExperimentTopic.BY_TYPE_STATUS).stream().map(Send::event).toList())
                .doesNotHaveDuplicates();
    }

    @Test
    void dadoEnvioLentoNoMeioDaRodada_quandoPublicar_deveEnviarOsPendentesEmSeguidaSemPerdaERegistrarOMaiorAtraso() throws Exception {
        // Given: o primeiro envio do evento 5 (instante 0,5 s) demora 350 ms
        List<ExperimentTopic> topics = List.of(ExperimentTopic.values());
        sender.slowDownAfterSend(5 * topics.size(), 350_000_000L);

        // When
        PublishSummary summary = publisher.publish(topics, new EventGenerator(Distribution.UNIFORM, 42), 10, Duration.ofSeconds(2));

        // Then: os eventos 6, 7 e 8 saem juntos em 0,85 s, o 9 volta ao horário, e o pior atraso é o do 6 (250 ms)
        assertThat(summary.eventsPerTopic()).isEqualTo(20);
        assertThat(summary.maxDelay()).isEqualTo(Duration.ofMillis(250));
        for (ExperimentTopic topic : topics) {
            List<Send> sends = sender.sendsTo(topic);
            assertThat(sends).hasSize(20).extracting(Send::event).doesNotHaveDuplicates();
            assertThat(sends.subList(6, 10)).extracting(Send::nanoTime).containsExactly(
                    START + 850_000_000L, START + 850_000_000L, START + 850_000_000L, START + 9 * TENTH_OF_SECOND);
        }
    }

    @Test
    void dadoDuracaoZero_quandoPublicar_naoDeveEnviarNada() throws Exception {
        // Given
        List<ExperimentTopic> topics = List.of(ExperimentTopic.values());

        // When
        PublishSummary summary = publisher.publish(topics, new EventGenerator(Distribution.UNIFORM, 42), 10, Duration.ZERO);

        // Then
        assertThat(summary.eventsPerTopic()).isZero();
        assertThat(sender.sends).isEmpty();
    }

    private record Send(long nanoTime, ExperimentTopic topic, ServiceOrderEvent event) {
    }

    /** Relógio que só anda quando alguém dorme ou quando o teste o adianta. */
    private static final class FakeTicker implements Ticker {

        private long now;

        private FakeTicker(long start) {
            this.now = start;
        }

        @Override
        public long nanoTime() {
            return now;
        }

        @Override
        public void sleepUntil(long nanoTime) {
            now = Math.max(now, nanoTime);
        }

        private void advance(long nanos) {
            now += nanos;
        }
    }

    private static final class RecordingSender implements EventSender {

        private final FakeTicker ticker;
        private final List<Send> sends = new ArrayList<>();
        private int slowSendIndex = -1;
        private long slowSendNanos;

        private RecordingSender(FakeTicker ticker) {
            this.ticker = ticker;
        }

        /** O envio de número {@code sendIndex} (contando de 0, em todos os tópicos) demora {@code nanos}. */
        private void slowDownAfterSend(int sendIndex, long nanos) {
            this.slowSendIndex = sendIndex;
            this.slowSendNanos = nanos;
        }

        @Override
        public void send(ExperimentTopic topic, ServiceOrderEvent event) {
            sends.add(new Send(ticker.nanoTime(), topic, event));
            if (sends.size() - 1 == slowSendIndex) {
                ticker.advance(slowSendNanos);
            }
        }

        private List<Send> sendsTo(ExperimentTopic topic) {
            return sends.stream().filter(send -> send.topic() == topic).toList();
        }
    }
}
