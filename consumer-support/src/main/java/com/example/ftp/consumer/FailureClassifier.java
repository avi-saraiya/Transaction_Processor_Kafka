package com.example.ftp.consumer;

import com.example.ftp.events.InvalidEventException;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.dao.NonTransientDataAccessException;
import org.springframework.dao.RecoverableDataAccessException;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.messaging.converter.MessageConversionException;
import tools.jackson.core.JacksonException;

/**
 * THE failure policy for every consumer: is this failure worth retrying?
 *
 * <pre>
 *  TRANSIENT  (retry with backoff, then dead-letter)   PERMANENT  (dead-letter immediately)
 *  ─────────────────────────────────────────────────   ───────────────────────────────────────
 *  DB connection lost / pool exhausted / timeout        InvalidEventException (malformed JSON,
 *  deadlock or lock timeout                               missing field, bad version, event
 *  DuplicateKeyException (a race; the retry takes          contradicts the source of truth)
 *    the idempotent "already applied" path)             Other DataIntegrityViolation (a CHECK or
 *  anything unknown (retry, bounded)                      FK broken: a bug, won't fix itself)
 *                                                       Non-transient DB errors (bad SQL)
 *  BUSINESS OUTCOMES (e.g. insufficient funds) are not exceptions at all. They are stored as
 *  REJECTED and acknowledged, so they never reach this classifier.
 * </pre>
 *
 * <p>Decision order:
 * <ol>
 *   <li><b>SQLSTATE first.</b> If any cause is a {@link SQLException} with a known transient SQLSTATE,
 *       it is TRANSIENT. Lesson learned: Spring does not translate every PostgreSQL error. A real
 *       lock timeout (55P03) arrives as {@code UncategorizedSQLException}, a NON-transient type, so
 *       classifying by exception class alone dead-lettered it without a single retry.</li>
 *   <li>Otherwise walk the cause chain. For each cause, the most specific class in {@link #RETRYABLE}
 *       wins (DuplicateKeyException beats its superclass DataIntegrityViolationException).</li>
 *   <li>Unknown: TRANSIENT (bounded retries, then the DLT anyway).</li>
 * </ol>
 * The error handler asks THIS class for every failure ({@link DeadLetterErrorHandlerFactory}), so
 * there is exactly one source of truth.
 */
public final class FailureClassifier {

    public enum Classification { TRANSIENT, PERMANENT }

    /** true = retryable. Unlisted exceptions are retryable (bounded), so an unexpected glitch is not dead-lettered at once. */
    public static final Map<Class<? extends Throwable>, Boolean> RETRYABLE = Map.ofEntries(
            // permanent
            Map.entry(InvalidEventException.class, false),
            Map.entry(JacksonException.class, false),
            Map.entry(DeserializationException.class, false),
            Map.entry(MessageConversionException.class, false),
            Map.entry(DataIntegrityViolationException.class, false),
            Map.entry(NonTransientDataAccessException.class, false),
            Map.entry(ClassCastException.class, false),
            // transient (more specific than the permanent superclasses above)
            Map.entry(DuplicateKeyException.class, true),
            Map.entry(TransientDataAccessException.class, true),
            Map.entry(RecoverableDataAccessException.class, true),
            // DataAccessResourceFailureException (connection loss) extends NonTransientDataAccessException
            // in Spring's hierarchy, but for us a lost connection is the textbook transient failure.
            Map.entry(org.springframework.dao.DataAccessResourceFailureException.class, true));

    /**
     * PostgreSQL SQLSTATEs (and SQLSTATE classes) that mean "try again later".
     * 08xxx connection exception · 40001 serialization failure · 40P01 deadlock detected ·
     * 55P03 lock not available (lock_timeout) · 57014 query canceled (statement_timeout) ·
     * 57P01/57P02/57P03 admin shutdown / crash shutdown / cannot connect now · 53300 too many connections.
     */
    static final Set<String> TRANSIENT_SQL_STATES = Set.of("40001", "40P01", "55P03", "57014", "57P01", "57P02",
            "57P03", "53300");
    static final Set<String> TRANSIENT_SQL_STATE_CLASSES = Set.of("08");

    private FailureClassifier() {
    }

    public static Classification classify(Throwable failure) {
        if (hasTransientSqlState(failure)) {
            return Classification.TRANSIENT;
        }
        for (Throwable t = failure; t != null; t = t.getCause()) {
            Boolean retryable = mostSpecificMatch(t.getClass());
            if (retryable != null) {
                return retryable ? Classification.TRANSIENT : Classification.PERMANENT;
            }
            if (t.getCause() == t) {
                break;
            }
        }
        return Classification.TRANSIENT;
    }

    static boolean hasTransientSqlState(Throwable failure) {
        for (Throwable t = failure; t != null; t = t.getCause()) {
            if (t instanceof SQLException sql && sql.getSQLState() != null) {
                String state = sql.getSQLState();
                if (TRANSIENT_SQL_STATES.contains(state)
                        || (state.length() >= 2 && TRANSIENT_SQL_STATE_CLASSES.contains(state.substring(0, 2)))) {
                    return true;
                }
            }
            if (t.getCause() == t) {
                break;
            }
        }
        return false;
    }

    private static Boolean mostSpecificMatch(Class<?> type) {
        for (Class<?> c = type; c != null && c != Object.class; c = c.getSuperclass()) {
            Boolean v = RETRYABLE.get(c);
            if (v != null) {
                return v;
            }
        }
        return null;
    }

    /** For log messages and docs. */
    public static List<String> permanentTypes() {
        return RETRYABLE.entrySet().stream().filter(e -> !e.getValue()).map(e -> e.getKey().getSimpleName())
                .sorted().toList();
    }
}
