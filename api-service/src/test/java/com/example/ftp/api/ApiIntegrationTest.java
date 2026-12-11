package com.example.ftp.api;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import org.junit.jupiter.api.Tag;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Import;

/**
 * Shared setup for api-service integration tests. Every class uses identical configuration, so
 * Spring builds ONE context (and one Postgres + Kafka pair) and reuses it.
 *
 * <p>The scheduled outbox publisher is disabled. Tests call {@code OutboxPublisher.publishPending()}
 * directly, which makes publication deterministic instead of timing-based. Producer timeouts are
 * short so the Kafka-outage test fails fast.
 */
@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
@Tag("integration") // needs Docker; skip with -DexcludedGroups=integration
@SpringBootTest(properties = {
        "outbox.publisher.enabled=false",
        "outbox.publisher.send-timeout=PT10S",
        "spring.kafka.producer.properties.delivery.timeout.ms=5000",
        "spring.kafka.producer.properties.request.timeout.ms=3000",
        "spring.kafka.producer.properties.max.block.ms=3000"
})
@AutoConfigureMockMvc
@Import(TestcontainersConfiguration.class)
public @interface ApiIntegrationTest {
}
