package com.example.ftp.api.outbox;

import java.time.Duration;

/** Exponential backoff with a ceiling: initial, 2x, 4x, ... capped at max. */
public final class Backoff {

    private Backoff() {
    }

    /**
     * @param attempt 1-based number of the attempt that just failed
     * @return delay before the next attempt
     */
    public static Duration after(int attempt, Duration initial, Duration max) {
        if (attempt < 1) {
            return initial;
        }
        // Cap the exponent to avoid overflow. 2^20 * 1s is already far beyond any sane max.
        int exponent = Math.min(attempt - 1, 20);
        Duration candidate = initial.multipliedBy(1L << exponent);
        return candidate.compareTo(max) > 0 ? max : candidate;
    }
}
