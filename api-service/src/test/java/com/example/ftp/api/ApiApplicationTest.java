package com.example.ftp.api;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;

@SpringBootTest
@Import(TestcontainersConfiguration.class)
class ApiApplicationTest {

    @Autowired
    JdbcClient jdbc;

    @Test
    void flywayCreatesSchemaFromEmptyDatabase() {
        // The container starts empty, so every migration must have run successfully.
        Integer failed = jdbc.sql("SELECT count(*) FROM flyway_schema_history WHERE NOT success")
                .query(Integer.class).single();
        Integer applied = jdbc.sql("SELECT count(*) FROM flyway_schema_history WHERE success")
                .query(Integer.class).single();
        assertThat(failed).isZero();
        assertThat(applied).isGreaterThanOrEqualTo(2);

        Integer accounts = jdbc.sql("SELECT count(*) FROM accounts").query(Integer.class).single();
        assertThat(accounts).isEqualTo(2000);
    }
}
