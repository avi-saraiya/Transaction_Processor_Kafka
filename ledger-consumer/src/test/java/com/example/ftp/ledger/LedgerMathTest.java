package com.example.ftp.ledger;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.ftp.events.TransactionType;
import java.math.BigDecimal;
import org.junit.jupiter.api.Test;

class LedgerMathTest {

    @Test
    void debitSubtractsAndCreditAdds() {
        BigDecimal balance = new BigDecimal("100.00");
        assertThat(LedgerService.LedgerMath.balanceAfter(balance, TransactionType.DEBIT, new BigDecimal("42.75")))
                .isEqualByComparingTo("57.25");
        assertThat(LedgerService.LedgerMath.balanceAfter(balance, TransactionType.CREDIT, new BigDecimal("0.01")))
                .isEqualByComparingTo("100.01");
    }

    @Test
    void decimalArithmeticIsExact() {
        // With double this would be 0.30000000000000004.
        BigDecimal b = LedgerService.LedgerMath.balanceAfter(new BigDecimal("0.10"), TransactionType.CREDIT,
                new BigDecimal("0.20"));
        assertThat(b).isEqualByComparingTo("0.30");
    }

    @Test
    void overdraftProducesNegativeBalanceWhichTheServiceRejects() {
        assertThat(LedgerService.LedgerMath.balanceAfter(new BigDecimal("10.00"), TransactionType.DEBIT,
                new BigDecimal("10.01")).signum()).isNegative();
    }
}
