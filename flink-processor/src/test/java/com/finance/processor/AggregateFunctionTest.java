package com.finance.processor;

import com.finance.schema.Transaction;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;

class AggregateFunctionTest {

    @Test
    void testSumAggregator() {
        TransactionVelocityJob.SumAggregator aggregator = new TransactionVelocityJob.SumAggregator();
        Double accumulator = aggregator.createAccumulator();

        Transaction t1 = new Transaction("t1", "acc1", 100.0, "USD", 1L);
        accumulator = aggregator.add(t1, accumulator);
        assertEquals(100.0, accumulator);

        Transaction t2 = new Transaction("t2", "acc1", 50.50, "USD", 2L);
        accumulator = aggregator.add(t2, accumulator);
        assertEquals(150.50, accumulator);

        Transaction t3 = new Transaction("t3", "acc1", -25.0, "USD", 3L);
        accumulator = aggregator.add(t3, accumulator);
        assertEquals(125.50, accumulator);

        assertEquals(125.50, aggregator.getResult(accumulator));
    }

    @Test
    void testMerge() {
        TransactionVelocityJob.SumAggregator aggregator = new TransactionVelocityJob.SumAggregator();
        assertEquals(250.0, aggregator.merge(100.0, 150.0));
    }
}
