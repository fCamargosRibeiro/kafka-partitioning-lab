package com.partitioninglab.loadproducer;

import com.partitioninglab.serviceorder.api.ServiceOrderType;
import com.partitioninglab.serviceorder.api.StatusType;

import java.util.Random;

/** Como o gerador sorteia tipo e status de cada evento. */
public enum Distribution {

    /** Uniforme entre as 30 combinações: o desbalanceamento vem só da chave de baixa cardinalidade. */
    UNIFORM {
        @Override
        StatusType nextStatus(Random random) {
            return pick(StatusType.values(), random);
        }
    },

    /**
     * Enviesada como num sistema real: 60% OPEN, 20% PROCESSING e 5% para cada um dos outros quatro status.
     * As chaves com OPEN viram partições quentes.
     */
    SKEWED {
        @Override
        StatusType nextStatus(Random random) {
            int roll = random.nextInt(100);
            if (roll < 60) {
                return StatusType.OPEN;
            }
            if (roll < 80) {
                return StatusType.PROCESSING;
            }
            StatusType[] rest = {StatusType.CLOSED, StatusType.PAUSED, StatusType.WAITING_APPROVAL, StatusType.READY_RUN};
            return rest[(roll - 80) / 5];
        }
    };

    abstract StatusType nextStatus(Random random);

    /** O tipo é sempre uniforme; só o status muda de distribuição. */
    ServiceOrderType nextType(Random random) {
        return pick(ServiceOrderType.values(), random);
    }

    private static <T> T pick(T[] values, Random random) {
        return values[random.nextInt(values.length)];
    }
}
