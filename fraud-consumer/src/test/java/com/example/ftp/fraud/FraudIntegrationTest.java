package com.example.ftp.fraud;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;

/**
 * Shared setup for fraud integration tests: one cached context with real Postgres and Kafka.
 * The schema is built by running api-service's Flyway scripts (the single source of truth).
 */
@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
@SpringBootTest(properties = {
        "spring.flyway.enabled=true",
        "spring.flyway.locations=filesystem:../api-service/src/main/resources/db/migration"
})
@Import(TestcontainersConfiguration.class)
public @interface FraudIntegrationTest {
}
