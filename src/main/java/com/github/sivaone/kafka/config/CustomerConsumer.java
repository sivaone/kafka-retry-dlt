package com.github.sivaone.kafka.config;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.sivaone.kafka.model.Customer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class CustomerConsumer {

    private static final Logger log = LoggerFactory.getLogger(CustomerConsumer.class);

    private final ObjectMapper objectMapper = new ObjectMapper();

    @KafkaListener(topics = "customer", groupId = "my-customers")
    public void listen(String payload) {
        try {
            Customer customer = objectMapper.readValue(payload, Customer.class);
            log.atInfo().log("Received customer payload: {}", customer);
        } catch (JsonProcessingException ex) {
            log.atError().setCause(ex).log("Invalid customer JSON payload: {}", payload);
        }
    }
}
