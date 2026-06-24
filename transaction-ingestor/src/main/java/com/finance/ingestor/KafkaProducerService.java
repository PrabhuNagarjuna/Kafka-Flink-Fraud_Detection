package com.finance.ingestor;

import com.finance.schema.Transaction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class KafkaProducerService {

    private static final Logger LOG = LoggerFactory.getLogger(KafkaProducerService.class);
    private static final String TOPIC = "raw-transactions";

    private final KafkaTemplate<String, Transaction> kafkaTemplate;

    public KafkaProducerService(KafkaTemplate<String, Transaction> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void sendTransaction(TransactionEvent event) {
        var transaction = Transaction.newBuilder()
                .setTransactionId(event.transactionId())
                .setAccountId(event.accountId())
                .setAmount(event.amount())
                .setCurrency(event.currency())
                .setTimestamp(event.timestamp())
                .build();

        kafkaTemplate.send(TOPIC, transaction.getAccountId().toString(), transaction)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        LOG.error("Failed to send transaction to Kafka", ex);
                    } else {
                        LOG.info("Sent transaction: {}", transaction.getTransactionId());
                    }
                });
    }
}
