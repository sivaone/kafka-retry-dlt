package com.github.sivaone.kafka.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
public class CustomerKafkaConfig {

    private static final Logger log = LoggerFactory.getLogger(CustomerKafkaConfig.class);

    /** 3 retries, 2 second interval between each attempt. */
    private static final long RETRY_INTERVAL_MS = 2_000L;
    private static final long MAX_ATTEMPTS      = 3L;

    @Bean
    public DefaultErrorHandler customerErrorHandler() {
        // Retry up to MAX_ATTEMPTS times, waiting RETRY_INTERVAL_MS between each.
        FixedBackOff backOff = new FixedBackOff(RETRY_INTERVAL_MS, MAX_ATTEMPTS);
        DefaultErrorHandler errorHandler = new DefaultErrorHandler(backOff);
        errorHandler.setRetryListeners((record, ex, deliveryAttempt) ->
                log.atWarn().log("Retry attempt {} for topic {} offset {} — {}",
                        deliveryAttempt, record.topic(), record.offset(), ex.getMessage()));
        return errorHandler;
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> customerContainerFactory(
            ConsumerFactory<String, String> kafkaConsumerFactory) {
        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        // Reuse Spring Boot's auto-configured consumer factory from application.properties
        factory.setConsumerFactory(kafkaConsumerFactory);
        // Only customize: attach the error handler with retries
        factory.setCommonErrorHandler(customerErrorHandler());
        return factory;
    }
}



