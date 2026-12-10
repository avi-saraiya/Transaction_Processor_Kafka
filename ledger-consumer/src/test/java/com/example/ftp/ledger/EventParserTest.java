package com.example.ftp.ledger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.example.ftp.events.InvalidEventException;
import com.example.ftp.events.TransactionType;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

class EventParserTest {

    private final EventParser parser = new EventParser(JsonMapper.builder().build());

    private static String json(String overrides) {
        String base = """
                "eventId":"0b6f5f8e-6a3e-4c55-9d1e-2b2a4f0c9a11","eventType":"TransactionCreated","schemaVersion":1,
                "transactionId":"txn-1","accountId":"acct-2001","type":"DEBIT","amount":42.75,"currency":"CAD",
                "merchant":"Shop","occurredAt":"2026-12-10T15:00:00Z","publishedAt":"2026-12-10T15:00:01Z"
                """;
        return "{" + base + overrides + "}";
    }

    @Test
    void parsesValidEventWithExactAmount() {
        var e = parser.parse(json(""));
        assertThat(e.type()).isEqualTo(TransactionType.DEBIT);
        assertThat(e.amount()).isEqualByComparingTo("42.75");
    }

    @Test
    void ignoresUnknownFields() {
        assertThat(parser.parse(json(",\"newOptionalField\":true")).transactionId()).isEqualTo("txn-1");
    }

    @Test
    void rejectsMalformedJson() {
        assertThatThrownBy(() -> parser.parse("{not json")).isInstanceOf(InvalidEventException.class)
                .hasMessageContaining("Malformed");
    }

    @Test
    void rejectsEmptyValue() {
        assertThatThrownBy(() -> parser.parse("")).isInstanceOf(InvalidEventException.class);
        assertThatThrownBy(() -> parser.parse(null)).isInstanceOf(InvalidEventException.class);
    }

    @Test
    void rejectsMissingRequiredFields() {
        assertThatThrownBy(() -> parser.parse("{\"eventType\":\"TransactionCreated\",\"schemaVersion\":1}"))
                .isInstanceOf(InvalidEventException.class)
                .hasMessageContaining("transactionId is required")
                .hasMessageContaining("amount is required");
    }

    @Test
    void rejectsUnsupportedSchemaVersion() {
        String v2 = json("").replace("\"schemaVersion\":1", "\"schemaVersion\":2");
        assertThatThrownBy(() -> parser.parse(v2)).hasMessageContaining("unsupported schemaVersion 2");
    }

    @Test
    void rejectsWrongEventType() {
        String other = json("").replace("TransactionCreated", "TransactionReversed");
        assertThatThrownBy(() -> parser.parse(other)).hasMessageContaining("eventType");
    }

    @Test
    void rejectsNonPositiveAmount() {
        String zero = json("").replace("42.75", "0");
        assertThatThrownBy(() -> parser.parse(zero)).hasMessageContaining("amount must be > 0");
    }

    @Test
    void rejectsUnknownTransactionType() {
        String bad = json("").replace("\"DEBIT\"", "\"REFUND\"");
        assertThatThrownBy(() -> parser.parse(bad)).isInstanceOf(InvalidEventException.class);
    }
}
