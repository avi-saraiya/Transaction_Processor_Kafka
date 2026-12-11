package com.example.ftp.consumer;

import static com.example.ftp.consumer.FailureClassifier.Classification.PERMANENT;
import static com.example.ftp.consumer.FailureClassifier.Classification.TRANSIENT;
import static org.assertj.core.api.Assertions.assertThat;

import com.example.ftp.events.InvalidEventException;
import java.sql.SQLException;
import org.junit.jupiter.api.Test;
import org.springframework.dao.CannotAcquireLockException;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.jdbc.BadSqlGrammarException;
import org.springframework.jdbc.CannotGetJdbcConnectionException;
import org.springframework.kafka.listener.ListenerExecutionFailedException;

class FailureClassifierTest {

    /** Spring Kafka wraps listener exceptions. Classification must look through the wrapper. */
    private static Exception wrapped(Throwable cause) {
        return new ListenerExecutionFailedException("listener failed", cause);
    }

    @Test
    void invalidEventsArePermanent() {
        assertThat(FailureClassifier.classify(wrapped(new InvalidEventException("bad")))).isEqualTo(PERMANENT);
    }

    @Test
    void connectionAndTimeoutProblemsAreTransient() {
        assertThat(FailureClassifier.classify(wrapped(new CannotGetJdbcConnectionException("down"))))
                .isEqualTo(TRANSIENT);
        assertThat(FailureClassifier.classify(wrapped(new DataAccessResourceFailureException("down"))))
                .isEqualTo(TRANSIENT);
        assertThat(FailureClassifier.classify(wrapped(new QueryTimeoutException("slow")))).isEqualTo(TRANSIENT);
        assertThat(FailureClassifier.classify(wrapped(new CannotAcquireLockException("deadlock"))))
                .isEqualTo(TRANSIENT);
    }

    @Test
    void constraintViolationsArePermanentExceptDuplicateKeyRaces() {
        assertThat(FailureClassifier.classify(wrapped(new DataIntegrityViolationException("check failed"))))
                .isEqualTo(PERMANENT);
        // Most specific match wins: DuplicateKeyException is a DataIntegrityViolationException,
        // but a retry goes through the idempotent "already applied" path, so it is worth retrying.
        assertThat(FailureClassifier.classify(wrapped(new DuplicateKeyException("race")))).isEqualTo(TRANSIENT);
    }

    @Test
    void programmingErrorsInSqlArePermanent() {
        assertThat(FailureClassifier.classify(wrapped(new BadSqlGrammarException("x", "SELEC", new SQLException()))))
                .isEqualTo(PERMANENT);
    }

    /** Regression: the REAL shape of a PostgreSQL lock timeout as Spring delivers it. */
    @Test
    void untranslatedPostgresLockTimeoutIsTransientBecauseOfItsSqlState() {
        var pgLockTimeout = new org.springframework.jdbc.UncategorizedSQLException("select ... for no key update",
                "SELECT ...", new SQLException("ERROR: canceling statement due to lock timeout", "55P03"));
        assertThat(FailureClassifier.classify(wrapped(pgLockTimeout))).isEqualTo(TRANSIENT);
    }

    @Test
    void transientSqlStatesWinOverExceptionClass() {
        assertThat(FailureClassifier.classify(wrapped(new org.springframework.jdbc.UncategorizedSQLException("t", "s",
                new SQLException("deadlock detected", "40P01"))))).isEqualTo(TRANSIENT);
        assertThat(FailureClassifier.classify(wrapped(new org.springframework.jdbc.UncategorizedSQLException("t", "s",
                new SQLException("connection failure", "08006"))))).isEqualTo(TRANSIENT);
        // A CHECK violation (23514) is not transient, so it stays PERMANENT.
        assertThat(FailureClassifier.classify(wrapped(new DataIntegrityViolationException("check",
                new SQLException("violates check constraint", "23514"))))).isEqualTo(PERMANENT);
    }

    @Test
    void unknownFailuresAreTransientSoTheyGetBoundedRetries() {
        assertThat(FailureClassifier.classify(wrapped(new IllegalStateException("?")))).isEqualTo(TRANSIENT);
    }
}
