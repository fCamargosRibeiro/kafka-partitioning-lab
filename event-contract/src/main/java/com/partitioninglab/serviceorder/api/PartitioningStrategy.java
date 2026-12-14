package com.partitioninglab.serviceorder.api;

/** Como o producer escolhe a partição de cada cenário. Não depende do cliente Kafka: cada producer traduz para a sua configuração. */
public enum PartitioningStrategy {

    /** Chave preenchida; o particionador padrão faz o hash da chave. */
    KEY_HASH,

    /** Sem chave, com um particionador que distribui em rodízio. */
    ROUND_ROBIN,

    /** Sem chave e sem particionador configurado: vale o padrão do cliente (sticky uniforme, KIP-794). */
    CLIENT_DEFAULT,

    /** Como o {@link #CLIENT_DEFAULT}, com lotes menores: o sticky troca de partição a cada lote cheio. O tamanho fica no producer. */
    CLIENT_DEFAULT_SMALL_BATCH
}
