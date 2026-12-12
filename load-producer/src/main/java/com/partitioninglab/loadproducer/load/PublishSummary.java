package com.partitioninglab.loadproducer.load;

import java.time.Duration;

/**
 * @param eventsPerTopic eventos enviados a cada tópico alvo (o mesmo número em todos)
 * @param maxDelay       o maior atraso de um evento em relação ao instante agendado
 */
record PublishSummary(long eventsPerTopic, Duration maxDelay) {
}
