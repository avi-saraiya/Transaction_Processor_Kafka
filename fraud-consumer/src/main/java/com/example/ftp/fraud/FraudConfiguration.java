package com.example.ftp.fraud;

import com.example.ftp.consumer.ConsumerErrorHandlingConfiguration;
import com.example.ftp.events.TransactionCreatedEventParser;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import tools.jackson.databind.json.JsonMapper;

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(FraudProperties.class)
@Import(ConsumerErrorHandlingConfiguration.class)
class FraudConfiguration {

    @Bean
    TransactionCreatedEventParser transactionCreatedEventParser(JsonMapper json) {
        return new TransactionCreatedEventParser(json);
    }

    @Bean
    FraudRules fraudRules(FraudProperties props) {
        return new FraudRules(props);
    }
}
