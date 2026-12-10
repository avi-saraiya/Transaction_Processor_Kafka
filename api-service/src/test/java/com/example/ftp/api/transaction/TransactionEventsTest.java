package com.example.ftp.api.transaction;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.ftp.events.TransactionCreatedEvent;
import com.example.ftp.events.TransactionType;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

class TransactionEventsTest {

    private final Transaction txn = new Transaction("txn-1", "key-1", "h".repeat(64), "acct-2001",
            TransactionType.DEBIT, new BigDecimal("42.7500"), "CAD", "Shop",
            Instant.parse("2026-12-10T15:00:00Z"), TransactionStatus.ACCEPTED, null,
            Instant.now(), Instant.now());

    @Test
    void mapsBusinessFieldsAndVersion() {
        UUID id = UUID.randomUUID();
        TransactionCreatedEvent e = TransactionEvents.created(txn, id);

        assertThat(e.eventId()).isEqualTo(id.toString());
        assertThat(e.eventType()).isEqualTo("TransactionCreated");
        assertThat(e.schemaVersion()).isEqualTo(1);
        assertThat(e.transactionId()).isEqualTo("txn-1");
        assertThat(e.accountId()).isEqualTo("acct-2001");
        assertThat(e.amount()).isEqualByComparingTo("42.75");
        assertThat(e.publishedAt()).isNull();
    }

    @Test
    void jsonRoundTripPreservesExactAmountAndTimestamps() {
        JsonMapper mapper = JsonMapper.builder().build();
        TransactionCreatedEvent original = TransactionEvents.created(txn, UUID.randomUUID())
                .withPublishedAt(Instant.parse("2026-12-10T15:00:01Z"));

        String json = mapper.writeValueAsString(original);
        TransactionCreatedEvent back = mapper.readValue(json, TransactionCreatedEvent.class);

        assertThat(back).usingRecursiveComparison().withComparatorForType(BigDecimal::compareTo, BigDecimal.class)
                .isEqualTo(original);
    }
}
