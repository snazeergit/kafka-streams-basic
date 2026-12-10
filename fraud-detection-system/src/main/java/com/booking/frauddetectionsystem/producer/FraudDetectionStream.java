package com.booking.frauddetectionsystem.producer;


import com.booking.frauddetectionsystem.event.Transaction;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.KStream;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import tools.jackson.databind.ObjectMapper;

@Configuration
@EnableKafkaStreams
@Slf4j
public class FraudDetectionStream {

    @Value("${spring.kafka.source.topic.name}")
    private String sourceTopic;

    @Value("${spring.kafka.destination.topic.name}")
    private String destinationTopic;

    private final ObjectMapper objectMapper;

    public FraudDetectionStream(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    @Bean
    public KStream<String, String> fraudDetectStream(StreamsBuilder builder) {

        //1. Read messages from the input topic
        KStream<String, String> stream = builder.stream(sourceTopic);

        //2. Process the stream to detect fraudulent transactions
        KStream<String, String> fraudTransactionKStream = stream
                .filter((key, value) -> isSuspicious(value))
                .peek((key, value) -> {
                    log.warn("⚠️ FRAUD ALERT- transactionId= {}, value={}", key, value);
                });

        //3. Write detected fraudulent transactions to destination topic(fraudulent-topic)
        fraudTransactionKStream.to(destinationTopic);
        return fraudTransactionKStream;
    }

    private boolean isSuspicious(String tx) {
        try {
            Transaction transaction = objectMapper.readValue(tx, Transaction.class);
            return transaction.amount() > 10000; //simple fraud rule
        } catch (Exception e) {
            log.warn("Skipping a transaction that could not be parsed as JSON", e);
            return false;
        }
    }

}
