package com.example.ftp.ledger;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;

/**
 * Shared setup for ledger integration tests (one cached context, one Postgres and one Kafka).
 *
 * <p>In production ledger-consumer never runs migrations, because api-service owns the schema.
 * Tests build the schema by running api-service's Flyway scripts straight from that module's
 * source folder, so there is one source of truth and no copied DDL.
 */
@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
@SpringBootTest(properties = {
        "spring.flyway.enabled=true",
        "spring.flyway.locations=filesystem:../api-service/src/main/resources/db/migration"
})
@Import(TestcontainersConfiguration.class)
public @interface LedgerIntegrationTest {
}
