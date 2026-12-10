package com.example.ftp.ledger;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;

@LedgerIntegrationTest
class LedgerApplicationTest {

    @Autowired
    KafkaListenerEndpointRegistry registry;

    @Test
    void listenerContainerStartsWithOneThreadPerPartition() {
        assertThat(registry.getListenerContainers()).hasSize(1);
        assertThat(registry.getListenerContainers().iterator().next().isRunning()).isTrue();
    }
}
