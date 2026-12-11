package com.booking.kafkatxproducer.producer;

import lombok.extern.slf4j.Slf4j;
import com.booking.kafkatxproducer.event.Transaction;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.concurrent.ThreadLocalRandom;

@Service
@Slf4j
public class TransactionPublisher {

    @Value("${spring.kafka.topic.name}")
    private String topicName;

    private final KafkaTemplate<String, Transaction> kafkaTemplate;

    public TransactionPublisher(KafkaTemplate<String, Transaction> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public String publishTransactions() {
        for (int i = 0; i < 50; i++) {
            String transactionId = "tx-" + System.currentTimeMillis() + "-" + i;
            double amount = ThreadLocalRandom.current().nextDouble(8000, 11000);
            Transaction tx = new Transaction(
                    transactionId,
                    "USER_" + i,
                    amount,
                    LocalDateTime.now().toString());

            kafkaTemplate.send(topicName, transactionId, tx);
            log.info("Publishing transaction {} to topic {}", transactionId, topicName);
        }

        return "✅ 50 transactions sent to Kafka.";
    }
}
