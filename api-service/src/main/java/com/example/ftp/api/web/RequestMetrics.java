package com.example.ftp.api.web;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.EnumMap;
import java.util.Map;
import org.springframework.stereotype.Component;

/**
 * Business-level request outcomes: {@code transactions.requests{outcome=...}}.
 * {@code http.server.requests} (built in) gives rate, latency and status code. This counter says what
 * happened in domain terms, such as "replayed" versus "created", which a status code alone can't express
 * as clearly on a dashboard.
 */
@Component
public class RequestMetrics {

    public enum Outcome { CREATED, REPLAYED, INVALID, MALFORMED, CONFLICT, UNPROCESSABLE }

    private final Map<Outcome, Counter> counters = new EnumMap<>(Outcome.class);

    public RequestMetrics(MeterRegistry meters) {
        for (Outcome o : Outcome.values()) {
            counters.put(o, Counter.builder("transactions.requests")
                    .description("POST /api/v1/transactions outcomes")
                    .tag("outcome", o.name().toLowerCase())
                    .register(meters));
        }
    }

    public void record(Outcome outcome) {
        counters.get(outcome).increment();
    }
}
