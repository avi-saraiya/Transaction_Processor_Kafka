package com.example.ftp.ledger;

import com.example.ftp.events.TransactionCreatedEventParser;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import tools.jackson.databind.json.JsonMapper;

@Configuration(proxyBeanMethods = false)
class LedgerConfiguration {

    @Bean
    TransactionCreatedEventParser transactionCreatedEventParser(JsonMapper json) {
        return new TransactionCreatedEventParser(json);
    }
}
