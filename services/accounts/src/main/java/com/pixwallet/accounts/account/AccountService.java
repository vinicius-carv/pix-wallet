package com.pixwallet.accounts.account;

import com.pixwallet.accounts.ApiException;
import com.pixwallet.accounts.Mask;
import java.util.List;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;

@Service
public class AccountService {
    private static final Logger log = LoggerFactory.getLogger(AccountService.class);

    public record Account(UUID accountId, String holderName, String type) {}

    private static final RowMapper<Account> ROW =
            (rs, n) -> new Account(rs.getObject("id", UUID.class), rs.getString("holder_name"), rs.getString("type"));

    private final JdbcClient jdbc;

    AccountService(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    private static final int MAX_NAME = 120;

    public Account create(String holderName, String type, String cpf, String cnpj) {
        if (holderName == null || holderName.isBlank() || holderName.trim().length() > MAX_NAME)
            throw new ApiException(HttpStatus.BAD_REQUEST, "INVALID_REQUEST", "holderName is required (max " + MAX_NAME + " chars)");
        if (holderName.chars().anyMatch(Character::isISOControl))
            throw new ApiException(HttpStatus.BAD_REQUEST, "INVALID_REQUEST", "holderName contains invalid characters");

        // the thin client may send empty strings for unused fields
        if (cpf != null && cpf.isBlank()) cpf = null;
        if (cnpj != null && cnpj.isBlank()) cnpj = null;
        String t = type == null ? "PERSON" : type;
        if (!t.equals("PERSON") && !t.equals("MERCHANT"))
            throw new ApiException(HttpStatus.BAD_REQUEST, "INVALID_REQUEST", "type must be PERSON or MERCHANT");
        boolean merchant = t.equals("MERCHANT");
        if (merchant ? !Cnpj.isValid(cnpj) || cpf != null : cnpj != null) {
            if (merchant) throw new ApiException(HttpStatus.BAD_REQUEST, "INVALID_CNPJ", "A valid CNPJ (and no CPF) is required for MERCHANT");
            throw new ApiException(HttpStatus.BAD_REQUEST, "INVALID_REQUEST", "cnpj is only valid for MERCHANT");
        }
        if (!merchant && !Cpf.isValid(cpf)) throw new ApiException(HttpStatus.BAD_REQUEST, "INVALID_CPF", "Invalid CPF");
        UUID id = UUID.randomUUID();
        String doc = merchant ? Cnpj.digits(cnpj) : Cpf.digits(cpf);
        String name = holderName.trim();
        try {
            jdbc.sql("INSERT INTO accounts (id, holder_name, type, cpf, cnpj) VALUES (?, ?, ?, ?, ?)")
                    .params(id, name, t, merchant ? null : doc, merchant ? doc : null)
                    .update();
        } catch (DuplicateKeyException e) {
            log.info("Account creation rejected, document already registered type={} doc={}", t, Mask.tail(doc));
            throw merchant
                    ? new ApiException(HttpStatus.CONFLICT, "CNPJ_ALREADY_REGISTERED", "An account with this CNPJ already exists")
                    : new ApiException(HttpStatus.CONFLICT, "ACCOUNT_EXISTS", "An account with this CPF already exists");
        }
        log.info("Account created accountId={} type={} doc={}", id, t, Mask.tail(doc));
        return new Account(id, name, t);
    }

    public List<Account> list(String limitParam) {
        int limit = 50;
        if (limitParam != null) {
            try {
                limit = Integer.parseInt(limitParam.trim());
            } catch (NumberFormatException e) {
                limit = 0;
            }
        }
        if (limit < 1 || limit > 100)
            throw new ApiException(HttpStatus.BAD_REQUEST, "INVALID_REQUEST", "limit must be an integer between 1 and 100");
        return jdbc.sql("SELECT id, holder_name, type FROM accounts ORDER BY created_at DESC, id DESC LIMIT ?")
                .param(limit).query(ROW).list();
    }

    public Account get(UUID id) {
        return jdbc.sql("SELECT id, holder_name, type FROM accounts WHERE id = ?").param(id)
                .query(ROW)
                .optional()
                .orElseThrow(() -> new ApiException(HttpStatus.NOT_FOUND, "ACCOUNT_NOT_FOUND", "Account not found"));
    }
}
