package com.example.ftp.api.outbox;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/** Explicit-SQL access to {@code outbox_events}. */
@Repository
public class OutboxRepository {

    private final JdbcClient jdbc;

    public OutboxRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /** Called inside the API's DB transaction, so it commits or rolls back with the transaction row. */
    public void insert(UUID eventId, String aggregateId, String topic, String messageKey, String eventType,
            int schemaVersion, String payloadJson) {
        jdbc.sql("""
                        INSERT INTO outbox_events (event_id, aggregate_id, topic, message_key, event_type,
                                                   schema_version, payload)
                        VALUES (:eventId, :aggregateId, :topic, :messageKey, :eventType, :schemaVersion,
                                CAST(:payload AS jsonb))
                        """)
                .param("eventId", eventId)
                .param("aggregateId", aggregateId)
                .param("topic", topic)
                .param("messageKey", messageKey)
                .param("eventType", eventType)
                .param("schemaVersion", schemaVersion)
                .param("payload", payloadJson)
                .update();
    }

    /**
     * Atomically claims up to {@code limit} publishable rows for this publisher instance.
     *
     * <p>{@code FOR UPDATE SKIP LOCKED}: rows another instance is claiming right now are skipped, not
     * waited on. The row locks last only for this single short statement. Ownership during the
     * (slow, network-bound) Kafka send comes from the <b>lease</b> ({@code locked_until}), not from a
     * held DB lock. No database lock is ever held while waiting on Kafka.
     */
    public List<OutboxEvent> claimBatch(int limit, Duration lease) {
        List<OutboxEvent> claimed = jdbc.sql("""
                        UPDATE outbox_events o
                           SET locked_until  = now() + make_interval(secs => :leaseSeconds),
                               attempt_count = o.attempt_count + 1
                         WHERE o.event_id IN (
                               SELECT event_id
                                 FROM outbox_events
                                WHERE published_at IS NULL
                                  AND parked_at IS NULL
                                  AND next_attempt_at <= now()
                                  AND (locked_until IS NULL OR locked_until < now())
                                ORDER BY created_at, event_id
                                LIMIT :limit
                                  FOR UPDATE SKIP LOCKED)
                        RETURNING o.event_id, o.aggregate_id, o.topic, o.message_key, o.event_type,
                                  o.schema_version, o.payload::text AS payload, o.created_at, o.attempt_count
                        """)
                .param("leaseSeconds", (double) lease.toMillis() / 1000.0)
                .param("limit", limit)
                .query(OutboxRepository::mapRow)
                .list();
        // RETURNING order is not guaranteed. Publish oldest first.
        return claimed.stream()
                .sorted(Comparator.comparing(OutboxEvent::createdAt).thenComparing(OutboxEvent::eventId))
                .toList();
    }

    public void markPublished(UUID eventId) {
        jdbc.sql("""
                        UPDATE outbox_events
                           SET published_at = now(), locked_until = NULL, last_error = NULL
                         WHERE event_id = :id AND published_at IS NULL
                        """)
                .param("id", eventId)
                .update();
    }

    /**
     * Releases the claim and schedules a retry after {@code backoff}. Parks the row once
     * {@code maxAttempts} is reached.
     *
     * @return true if the row was parked
     */
    public boolean markFailed(UUID eventId, String error, Duration backoff, int maxAttempts) {
        return Boolean.TRUE.equals(jdbc.sql("""
                        UPDATE outbox_events
                           SET locked_until    = NULL,
                               last_error      = :error,
                               next_attempt_at = now() + make_interval(secs => :backoffSeconds),
                               parked_at       = CASE WHEN attempt_count >= :maxAttempts THEN now() END
                         WHERE event_id = :id AND published_at IS NULL
                        RETURNING parked_at IS NOT NULL
                        """)
                .param("id", eventId)
                .param("error", truncate(error, 1000))
                .param("backoffSeconds", (double) backoff.toMillis() / 1000.0)
                .param("maxAttempts", maxAttempts)
                .query(Boolean.class)
                .optional()
                .orElse(false));
    }

    public long countPending() {
        return jdbc.sql("SELECT count(*) FROM outbox_events WHERE published_at IS NULL AND parked_at IS NULL")
                .query(Long.class).single();
    }

    public long countParked() {
        return jdbc.sql("SELECT count(*) FROM outbox_events WHERE parked_at IS NOT NULL")
                .query(Long.class).single();
    }

    /** Age in seconds of the oldest unpublished event: "how far behind is the publisher?" */
    public double oldestPendingAgeSeconds() {
        return jdbc.sql("""
                        SELECT COALESCE(EXTRACT(EPOCH FROM (now() - min(created_at))), 0)
                          FROM outbox_events WHERE published_at IS NULL AND parked_at IS NULL
                        """)
                .query(Double.class).single();
    }

    private static String truncate(String s, int max) {
        if (s == null) {
            return null;
        }
        return s.length() <= max ? s : s.substring(0, max);
    }

    private static OutboxEvent mapRow(ResultSet rs, int rowNum) throws SQLException {
        return new OutboxEvent(
                rs.getObject("event_id", UUID.class),
                rs.getString("aggregate_id"),
                rs.getString("topic"),
                rs.getString("message_key"),
                rs.getString("event_type"),
                rs.getInt("schema_version"),
                rs.getString("payload"),
                rs.getTimestamp("created_at").toInstant(),
                rs.getInt("attempt_count"));
    }
}
