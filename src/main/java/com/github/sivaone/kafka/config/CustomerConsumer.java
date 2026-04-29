package com.github.sivaone.kafka.config;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.sivaone.kafka.model.Customer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

@Component
public class CustomerConsumer {

    private static final Logger log = LoggerFactory.getLogger(CustomerConsumer.class);

    private final ObjectMapper objectMapper = new ObjectMapper();

    @KafkaListener(topics = "customer", groupId = "my-customers", containerFactory = "customerContainerFactory")
    public void listen(String payload,
                       @Header(value = "kafka_receivedTopic", required = false) String topic,
                       @Header(value = "kafka_receivedPartitionId", required = false) Integer partition,
                       @Header(value = "kafka_offset", required = false) Long offset) {
        try {
            Customer customer = objectMapper.readValue(payload, Customer.class);
            log.atInfo().log("Received customer payload: {} | Topic: {} | Partition: {} | Offset: {}",
                    customer, topic, partition, offset);
            if(customer.getFirstName().equals("unknown")){
                throw new RuntimeException("Simulated error for testing");
            }
        } catch (JsonProcessingException ex) {
            log.atError().setCause(ex).log("Invalid customer JSON payload: {} | Topic: {} | Partition: {} | Offset: {}",
                    payload, topic, partition, offset);
        }
    }
}
