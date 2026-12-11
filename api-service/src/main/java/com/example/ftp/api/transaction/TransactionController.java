package com.example.ftp.api.transaction;

import com.example.ftp.api.web.RequestMetrics;
import jakarta.validation.Valid;
import java.net.URI;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * HTTP layer only: validation, status codes and mapping. Business decisions live in
 * {@link TransactionService}.
 */
@RestController
@RequestMapping("/api/v1/transactions")
public class TransactionController {

    /** Set on responses that replay an earlier result instead of creating a new transaction. */
    public static final String REPLAY_HEADER = "Idempotent-Replayed";

    private final TransactionService service;
    private final RequestMetrics metrics;

    public TransactionController(TransactionService service, RequestMetrics metrics) {
        this.service = service;
        this.metrics = metrics;
    }

    /**
     * 201 Created: new transaction accepted.
     * 200 OK + Idempotent-Replayed: true: identical retry, original transaction returned.
     * 400: invalid input. 409: idempotency key or transactionId reused with different content.
     * 422: well-formed but refers to an unknown account or the wrong currency.
     */
    @PostMapping
    public ResponseEntity<TransactionResponse> create(@Valid @RequestBody CreateTransactionRequest request) {
        TransactionService.CreateResult result = service.create(request);
        TransactionResponse body = TransactionResponse.from(result.transaction());
        URI location = URI.create("/api/v1/transactions/" + body.transactionId());
        if (result.created()) {
            metrics.record(RequestMetrics.Outcome.CREATED);
            return ResponseEntity.created(location).body(body);
        }
        metrics.record(RequestMetrics.Outcome.REPLAYED);
        return ResponseEntity.status(HttpStatus.OK)
                .location(location)
                .header(REPLAY_HEADER, "true")
                .body(body);
    }

    @GetMapping("/{transactionId}")
    public TransactionResponse get(@PathVariable String transactionId) {
        return TransactionResponse.from(service.get(transactionId));
    }
}
