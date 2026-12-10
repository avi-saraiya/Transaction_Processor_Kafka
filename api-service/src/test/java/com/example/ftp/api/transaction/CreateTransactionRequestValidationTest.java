package com.example.ftp.api.transaction;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.ftp.events.TransactionType;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validation;
import jakarta.validation.Validator;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Pure unit tests of the Bean Validation rules (no Spring context, no database). */
class CreateTransactionRequestValidationTest {

    private static jakarta.validation.ValidatorFactory factory;
    private static Validator validator;

    @BeforeAll
    static void setUp() {
        factory = Validation.buildDefaultValidatorFactory();
        validator = factory.getValidator();
    }

    @AfterAll
    static void tearDown() {
        factory.close();
    }

    private static CreateTransactionRequest valid() {
        return new CreateTransactionRequest("txn-100001", "request-100001", "acct-2001",
                TransactionType.DEBIT, new BigDecimal("42.75"), "CAD", "Example Grocery",
                Instant.parse("2026-12-10T15:00:00Z"));
    }

    private static Set<String> invalidFields(CreateTransactionRequest r) {
        Set<ConstraintViolation<CreateTransactionRequest>> v = validator.validate(r);
        return v.stream().map(c -> c.getPropertyPath().toString()).collect(Collectors.toSet());
    }

    private static CreateTransactionRequest withAmount(String amount) {
        var r = valid();
        return new CreateTransactionRequest(r.transactionId(), r.idempotencyKey(), r.accountId(), r.type(),
                amount == null ? null : new BigDecimal(amount), r.currency(), r.merchant(), r.occurredAt());
    }

    @Test
    void validRequestHasNoViolations() {
        assertThat(invalidFields(valid())).isEmpty();
    }

    @Test
    void requiredFieldsMustBePresent() {
        var r = new CreateTransactionRequest(null, " ", "", null, null, null, null, null);
        assertThat(invalidFields(r)).contains("transactionId", "idempotencyKey", "accountId", "type",
                "amount", "currency", "occurredAt");
    }

    @ParameterizedTest
    @ValueSource(strings = {"0", "0.00", "-1", "-0.01"})
    void amountMustBePositive(String amount) {
        assertThat(invalidFields(withAmount(amount))).containsExactly("amount");
    }

    @ParameterizedTest
    @ValueSource(strings = {"0.001", "10.555"})
    void amountMustHaveAtMostTwoDecimals(String amount) {
        assertThat(invalidFields(withAmount(amount))).containsExactly("amount");
    }

    @Test
    void amountHasAnUpperBound() {
        assertThat(invalidFields(withAmount("1000000.01"))).containsExactly("amount");
        assertThat(invalidFields(withAmount("1000000.00"))).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = {"USD", "cad", "EUR", "CA"})
    void onlyCadIsSupported(String currency) {
        var r = valid();
        var bad = new CreateTransactionRequest(r.transactionId(), r.idempotencyKey(), r.accountId(), r.type(),
                r.amount(), currency, r.merchant(), r.occurredAt());
        assertThat(invalidFields(bad)).containsExactly("currency");
    }

    @Test
    void transactionIdCharactersAreRestricted() {
        var r = valid();
        var bad = new CreateTransactionRequest("txn 1/../x", r.idempotencyKey(), r.accountId(), r.type(),
                r.amount(), r.currency(), r.merchant(), r.occurredAt());
        assertThat(invalidFields(bad)).containsExactly("transactionId");
    }
}
