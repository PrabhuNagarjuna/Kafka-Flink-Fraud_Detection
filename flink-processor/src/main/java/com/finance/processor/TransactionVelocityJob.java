package com.finance.processor;

import com.finance.schema.Transaction;
import com.finance.schema.VelocityAlert;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.formats.avro.registry.confluent.ConfluentRegistryAvroDeserializationSchema;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.SlidingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;

public class TransactionVelocityJob {

    private static final Logger LOG = LoggerFactory.getLogger(TransactionVelocityJob.class);
    private static final String KAFKA_BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String SCHEMA_REGISTRY_URL = "http://localhost:8081";
    private static final String RAW_TRANSACTIONS_TOPIC = "raw-transactions";
    private static final String VELOCITY_ALERTS_TOPIC = "velocity-alerts";

    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // --- Configuration ---
        env.setParallelism(4);
        env.enableCheckpointing(60000, CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setCheckpointTimeout(120000);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(30000);
        env.getCheckpointConfig().setMaxConcurrentCheckpoints(1);

        // --- Kafka Source ---
        KafkaSource<Transaction> source = KafkaSource.<Transaction>builder()
                .setBootstrapServers(KAFKA_BOOTSTRAP_SERVERS)
                .setTopics(RAW_TRANSACTIONS_TOPIC)
                .setGroupId("flink-fraud-detector")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(
                        ConfluentRegistryAvroDeserializationSchema.forSpecific(Transaction.class, SCHEMA_REGISTRY_URL))
                .build();

        // --- Data Stream ---
        DataStream<Transaction> transactions = env.fromSource(source,
                WatermarkStrategy.<Transaction>forBoundedOutOfOrderness(Duration.ofSeconds(1))
                        .withTimestampAssigner((event, timestamp) -> event.getTimestamp()),
                "Kafka Transaction Source");

        // --- Core Logic ---
        DataStream<VelocityAlert> alerts = transactions
                .keyBy(transaction -> transaction.getAccountId().toString())
                .window(SlidingEventTimeWindows.of(Time.minutes(5), Time.minutes(1)))
                .aggregate(new SumAggregator(), new AlertingWindowFunction());

        // --- Kafka Sink ---
        KafkaSink<VelocityAlert> sink = KafkaSink.<VelocityAlert>builder()
                .setBootstrapServers(KAFKA_BOOTSTRAP_SERVERS)
                .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                        .setTopic(VELOCITY_ALERTS_TOPIC)
                        .setValueSerializationSchema(new AvroValueSerializationSchema<>(VelocityAlert.class, SCHEMA_REGISTRY_URL))
                        .build()
                )
                .build();

        alerts.sinkTo(sink);

        LOG.info("Starting Flink job: TransactionVelocityJob");
        env.execute("Transaction Velocity Fraud Detector");
    }

    /**
     * Aggregates the total transaction amount.
     */
    public static class SumAggregator implements AggregateFunction<Transaction, Double, Double> {
        @Override
        public Double createAccumulator() {
            return 0.0;
        }

        @Override
        public Double add(Transaction value, Double accumulator) {
            return accumulator + value.getAmount();
        }

        @Override
        public Double getResult(Double accumulator) {
            return accumulator;
        }

        @Override
        public Double merge(Double a, Double b) {
            return a + b;
        }
    }

    /**
     * Emits an alert if the total transaction amount in a window exceeds a threshold.
     */
    public static class AlertingWindowFunction extends ProcessWindowFunction<Double, VelocityAlert, String, TimeWindow> {
        private static final double AMOUNT_THRESHOLD = 10000.0;

        @Override
        public void process(String key, Context context, Iterable<Double> elements, Collector<VelocityAlert> out) {
            Double totalAmount = elements.iterator().next();
            if (totalAmount > AMOUNT_THRESHOLD) {
                TimeWindow window = context.window();
                VelocityAlert alert = new VelocityAlert(
                        key,
                        totalAmount,
                        window.getStart(),
                        window.getEnd(),
                        "SUSPICIOUS_VELOCITY"
                );
                out.collect(alert);
                LOG.warn("High velocity alert for account {}: total amount {} in window [{}, {}]",
                        key, totalAmount, window.getStart(), window.getEnd());
            }
        }
    }
}
