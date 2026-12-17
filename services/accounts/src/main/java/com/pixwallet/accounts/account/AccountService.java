package com.pixwallet.accounts.account;

import com.pixwallet.accounts.ApiException;
import com.pixwallet.accounts.Mask;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;

@Service
public class AccountService {
    private static final Logger log = LoggerFactory.getLogger(AccountService.class);

    public record Account(UUID accountId, String holderName, String type) {}

    private final JdbcClient jdbc;

    AccountService(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public Account create(String holderName, String cpf) {
        if (holderName == null || holderName.isBlank())
            throw new ApiException(HttpStatus.BAD_REQUEST, "INVALID_REQUEST", "holderName is required");
        if (!Cpf.isValid(cpf)) throw new ApiException(HttpStatus.BAD_REQUEST, "INVALID_CPF", "Invalid CPF");
        UUID id = UUID.randomUUID();
        String digits = Cpf.digits(cpf);
        try {
            jdbc.sql("INSERT INTO accounts (id, holder_name, cpf) VALUES (?, ?, ?)")
                    .params(id, holderName.trim(), digits)
                    .update();
        } catch (DuplicateKeyException e) {
            log.info("Account creation rejected, CPF already registered cpf={}", Mask.tail(digits));
            throw new ApiException(HttpStatus.CONFLICT, "ACCOUNT_EXISTS", "An account with this CPF already exists");
        }
        log.info("Account created accountId={} cpf={}", id, Mask.tail(digits));
        return new Account(id, holderName.trim(), "PERSON");
    }

    public Account get(UUID id) {
        return jdbc.sql("SELECT id, holder_name FROM accounts WHERE id = ?").param(id)
                .query((rs, n) -> new Account(rs.getObject("id", UUID.class), rs.getString("holder_name"), "PERSON"))
                .optional()
                .orElseThrow(() -> new ApiException(HttpStatus.NOT_FOUND, "ACCOUNT_NOT_FOUND", "Account not found"));
    }
}
