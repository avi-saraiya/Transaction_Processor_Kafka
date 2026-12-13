package com.example.ftp.loadgen;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.SplittableRandom;
import org.junit.jupiter.api.Test;

class LoadGeneratorTest {

    private static LoadGenerator.Config config(String... args) {
        return LoadGenerator.Config.parse(args);
    }

    @Test
    void sameSeedGivesTheSameWorkload() {
        var c = config("--run-id=r1", "--accounts=10", "--seed=7");
        var a = new SplittableRandom(7);
        var b = new SplittableRandom(7);
        for (int i = 0; i < 50; i++) {
            String x = LoadGenerator.body(c, i, a).replaceAll("\"occurredAt\":\"[^\"]+\"", "");
            String y = LoadGenerator.body(c, i, b).replaceAll("\"occurredAt\":\"[^\"]+\"", "");
            assertThat(x).isEqualTo(y);
        }
    }

    @Test
    void transactionIdsCarryTheRunIdAndAccountsStayInRange() {
        var c = config("--run-id=expA-1", "--accounts=3", "--account-offset=10");
        var rnd = new SplittableRandom(1);
        assertThat(LoadGenerator.body(c, 0, rnd)).contains("\"transactionId\":\"expA-1-0\"").contains("acct-1010");
        assertThat(LoadGenerator.body(c, 4, rnd)).contains("\"transactionId\":\"expA-1-4\"").contains("acct-1011");
    }

    @Test
    void amountsArePositiveWithTwoDecimals() {
        var c = config("--run-id=r");
        var rnd = new SplittableRandom(3);
        for (int i = 0; i < 200; i++) {
            assertThat(LoadGenerator.body(c, i, rnd)).containsPattern("\"amount\":[1-9][0-9]{0,2}\\.[0-9]{2},");
        }
    }

    @Test
    void refusesNonSyntheticAccountsAndUnsafeRunIds() {
        assertThatThrownBy(() -> config("--accounts=2001")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> config("--run-id=bad id;")).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void refusesValuesThatWouldDivideByZeroOrBlockForever() {
        for (String bad : List.of("--rate=0", "--accounts=0", "--max-in-flight=0", "--count=0",
                "--account-offset=-1", "--debit-ratio=1.5")) {
            assertThatThrownBy(() -> config(bad)).as(bad).isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void percentileIsNearestRank() {
        List<Long> sorted = List.of(1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L, 10L);
        assertThat(LoadGenerator.percentile(sorted, 50)).isEqualTo(5);
        assertThat(LoadGenerator.percentile(sorted, 95)).isEqualTo(10);
        assertThat(LoadGenerator.percentile(List.of(), 95)).isZero();
    }
}
