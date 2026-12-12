package com.partitioninglab.contract;

import com.partitioninglab.domain.ServiceOrderType;
import com.partitioninglab.domain.StatusType;

import java.time.Instant;
import java.util.UUID;

/**
 * Evento publicado nos dois tópicos do experimento.
 *
 * @param id               identificador da ordem; é a chave do tópico balanceado
 * @param serviceOrderType tipo da ordem; junto com o status forma a chave do tópico por tipo+status
 * @param statusType       status da ordem; decide qual processor trata o evento
 * @param producedAt       instante da produção, para medir a latência até o processamento
 */
public record ServiceOrderEvent(UUID id,
                                ServiceOrderType serviceOrderType,
                                StatusType statusType,
                                Instant producedAt) {
}
