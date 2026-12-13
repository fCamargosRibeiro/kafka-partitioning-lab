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
    void dadoDuracaoZero_quandoPublicar_deveTerminarSemEnvios() throws Exception {
        // Given
        List<ExperimentTopic> topics = List.of(ExperimentTopic.values());

        // When
        PublishSummary summary = publisher.publish(topics, new EventGenerator(Distribution.UNIFORM, 42), 10, Duration.ZERO);

        // Then
        assertThat(summary.eventsPerTopic()).isZero();
        assertThat(sender.sends).isEmpty();
    }

    @Test
    void dadoTaxaAltaPorDuracaoLonga_quandoContarEventos_deveContarSemEstourarOLong() {
        // Given / When: 10.000/s por 30 dias; 10.000 × 30 dias em nanossegundos passa do Long.MAX_VALUE
        long events = PacedPublisher.eventCount(10_000, Duration.ofDays(30));

        // Then
        assertThat(events).isEqualTo(10_000L * 30 * 24 * 60 * 60);
    }

    @Test
    void dadoEventoAlemDeDezDiasA10MilPorSegundo_quandoAgendar_deveCalcularOInstanteSemEstourarOLong() {
        // Given: o evento de índice 10.000 × 11 dias; índice × 10^9 passa do Long.MAX_VALUE
        long index = 10_000L * 11 * 24 * 60 * 60;

        // When
        long offset = PacedPublisher.offsetNanos(index, 10_000);

        // Then
        assertThat(offset).isEqualTo(Duration.ofDays(11).toNanos());
    }

    @Test
    void dadoTaxaQueNaoDivideOSegundo_quandoAgendar_deveArredondarParaBaixoComoADivisaoExata() {
        // Given / When / Then: o evento 5 a 3/s sai em 5/3 s = 1.666.666.666 ns, e 1,5 s a 3/s dá 4 eventos
        assertThat(PacedPublisher.offsetNanos(5, 3)).isEqualTo(1_666_666_666L);
        assertThat(PacedPublisher.eventCount(3, Duration.ofMillis(1_500))).isEqualTo(4);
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
