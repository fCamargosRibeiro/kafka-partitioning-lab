package com.partitioninglab.loadproducer.load;

/** Relógio monotônico do ritmo de envio. Existe para os testes controlarem o tempo. */
interface Ticker {

    long nanoTime();

    /** Dorme até o instante dado, ou volta na hora se ele já passou. */
    void sleepUntil(long nanoTime) throws InterruptedException;
}
