package com.example.ftp.api.outbox;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import org.junit.jupiter.api.Test;

class BackoffTest {

    private static final Duration INITIAL = Duration.ofSeconds(1);
    private static final Duration MAX = Duration.ofSeconds(60);

    @Test
    void doublesEachAttempt() {
        assertThat(Backoff.after(1, INITIAL, MAX)).isEqualTo(Duration.ofSeconds(1));
        assertThat(Backoff.after(2, INITIAL, MAX)).isEqualTo(Duration.ofSeconds(2));
        assertThat(Backoff.after(3, INITIAL, MAX)).isEqualTo(Duration.ofSeconds(4));
        assertThat(Backoff.after(6, INITIAL, MAX)).isEqualTo(Duration.ofSeconds(32));
    }

    @Test
    void isCappedAtMax() {
        assertThat(Backoff.after(7, INITIAL, MAX)).isEqualTo(MAX);
        assertThat(Backoff.after(1_000, INITIAL, MAX)).isEqualTo(MAX);
    }

    @Test
    void nonPositiveAttemptUsesInitial() {
        assertThat(Backoff.after(0, INITIAL, MAX)).isEqualTo(INITIAL);
    }
}
