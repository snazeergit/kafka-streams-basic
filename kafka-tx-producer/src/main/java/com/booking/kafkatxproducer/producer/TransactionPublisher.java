package com.booking.kafkatxproducer.producer;

import lombok.extern.slf4j.Slf4j;
import com.booking.kafkatxproducer.event.Transaction;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import tools.jackson.databind.ObjectMapper;

import java.time.LocalDateTime;
import java.util.concurrent.ThreadLocalRandom;

@Service
@Slf4j
public class TransactionPublisher {

    @Value("${spring.kafka.topic.name}")
    private String topicName;

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private ObjectMapper mapper;

    public String publishTransactions() {
        for (int i = 0; i < 50; i++) {
            String transactionId = "tx-" + System.currentTimeMillis() + "-" + i;
            double amount = ThreadLocalRandom.current().nextDouble(8000, 11000);
            Transaction tx = new Transaction(
                    transactionId,
                    "USER_" + i,
                    amount,
                    LocalDateTime.now().toString());
            String jsonAsString=mapper.writeValueAsString(tx);
            kafkaTemplate.send(topicName, transactionId, jsonAsString);
            log.info("Publishing transaction {} to topic {}", transactionId, topicName);
        }

        return "✅ 50 transactions sent to Kafka.";
    }
}
