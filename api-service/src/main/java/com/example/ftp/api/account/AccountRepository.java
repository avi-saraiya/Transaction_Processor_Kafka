package com.example.ftp.api.account;

import java.util.Optional;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/** Read-only account lookups for the API. Only the ledger consumer changes balances. */
@Repository
public class AccountRepository {

    private final JdbcClient jdbc;

    public AccountRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /** Returns the account's currency, or empty if the account does not exist. */
    public Optional<String> findCurrency(String accountId) {
        return jdbc.sql("SELECT currency FROM accounts WHERE account_id = :id")
                .param("id", accountId)
                .query(String.class)
                .optional();
    }
}
