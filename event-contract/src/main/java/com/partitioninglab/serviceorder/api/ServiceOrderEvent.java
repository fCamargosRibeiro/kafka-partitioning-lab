package com.partitioninglab.serviceorder.api;

import java.time.Instant;
import java.util.UUID;

/**
 * Evento publicado nos tópicos de todos os cenários do experimento.
 *
 * @param id               identificador da ordem; não é chave de partição em nenhum cenário
 * @param serviceOrderType tipo da ordem; junto com o status forma a chave do tópico por tipo+status
 * @param statusType       status da ordem; decide qual processor trata o evento
 * @param producedAt       instante da produção, só informativo: a latência usa o timestamp do registro Kafka
 */
public record ServiceOrderEvent(UUID id,
                                ServiceOrderType serviceOrderType,
                                StatusType statusType,
                                Instant producedAt) {
}
