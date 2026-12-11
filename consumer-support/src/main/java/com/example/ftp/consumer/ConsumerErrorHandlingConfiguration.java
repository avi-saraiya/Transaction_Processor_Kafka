package com.example.ftp.consumer;

import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonErrorHandler;

/**
 * Import this into a consumer application. Spring Boot applies any {@link CommonErrorHandler} bean
 * to its auto-configured listener container factory, so every @KafkaListener gets the policy.
 * The KafkaTemplate (needed to write to the DLT) comes from {@code spring.kafka.producer.*}.
 */
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(ConsumerRetryProperties.class)
public class ConsumerErrorHandlingConfiguration {

    @Bean
    CommonErrorHandler deadLetterErrorHandler(KafkaTemplate<?, ?> template, ConsumerRetryProperties retry,
            MeterRegistry meters, ObjectProvider<DeadLetterCallback> callback) {
        return DeadLetterErrorHandlerFactory.create(template, retry, meters, callback.getIfAvailable());
    }
}
