package com.finance.ingestor;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

@Service
public class MqListenerService {

    private static final Logger LOG = LoggerFactory.getLogger(MqListenerService.class);

    private final XmlParserService xmlParserService;
    private final KafkaProducerService kafkaProducerService;

    public MqListenerService(XmlParserService xmlParserService, KafkaProducerService kafkaProducerService) {
        this.xmlParserService = xmlParserService;
        this.kafkaProducerService = kafkaProducerService;
    }

    @Scheduled(fixedRate = 100)
    public void pollMq() {
        // Simulate receiving an ISO 20022 XML message from IBM MQ
        String dummyXml = generateDummyXml();
        TransactionEvent event = xmlParserService.parseIso20022(dummyXml);
        if (event != null) {
            kafkaProducerService.sendTransaction(event);
        }
    }

    private String generateDummyXml() {
        var random = ThreadLocalRandom.current();
        var accountId = "account-" + random.nextInt(1, 10);
        var amount = Math.round(random.nextDouble(1.0, 5000.0) * 100.0) / 100.0;
        var currency = "USD";
        var transactionId = UUID.randomUUID().toString();
        var timestamp = System.currentTimeMillis();

        return String.format(
            "<PmtTx>" +
                "<TxId>%s</TxId>" +
                "<AcctId>%s</AcctId>" +
                "<Amt>%s</Amt>" +
                "<Ccy>%s</Ccy>" +
                "<Ts>%d</Ts>" +
            "</PmtTx>",
            transactionId, accountId, amount, currency, timestamp
        );
    }
}
