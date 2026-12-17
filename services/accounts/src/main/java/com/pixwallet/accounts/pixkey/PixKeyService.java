package com.pixwallet.accounts.pixkey;

import com.pixwallet.accounts.ApiException;
import com.pixwallet.accounts.Mask;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class PixKeyService {
    private static final Logger log = LoggerFactory.getLogger(PixKeyService.class);
    static final int MAX_KEYS = 5;

    public record Registered(KeyType keyType, String keyValue) {}

    public record Listed(KeyType type, String value) {}

    public record Resolved(UUID accountId, String holderNameMasked) {}

    private final JdbcClient jdbc;

    PixKeyService(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    @Transactional
    public Registered register(UUID accountId, KeyType type, String value) {
        if (type == null) throw new ApiException(HttpStatus.BAD_REQUEST, "INVALID_REQUEST", "type is required");
        // Row lock serialises concurrent registrations so the per-account limit cannot be raced past.
        // cpf is null for MERCHANT accounts, which may not hold CPF keys.
        String cpf = jdbc.sql("SELECT cpf FROM accounts WHERE id = ? FOR UPDATE")
                .param(accountId)
                .query((rs, n) -> Optional.ofNullable(rs.getString(1)))
                .optional()
                .orElseThrow(() -> new ApiException(HttpStatus.NOT_FOUND, "ACCOUNT_NOT_FOUND", "Account not found"))
                .orElse(null);
        if (type == KeyType.CPF && cpf == null)
            throw new ApiException(HttpStatus.UNPROCESSABLE_ENTITY, "CPF_KEY_NOT_ALLOWED", "Merchant accounts cannot register CPF keys");

        String normalized;
        if (type == KeyType.RANDOM) {
            normalized = UUID.randomUUID().toString();
        } else {
            try {
                normalized = PixKeyNormalizer.normalize(type, value);
            } catch (IllegalArgumentException e) {
                throw new ApiException(HttpStatus.BAD_REQUEST, "INVALID_KEY", "Invalid " + type + " key");
            }
        }
        if (type == KeyType.CPF && !normalized.equals(cpf))
            throw new ApiException(HttpStatus.UNPROCESSABLE_ENTITY, "CPF_MISMATCH", "CPF key must match the account CPF");

        int count = jdbc.sql("SELECT count(*) FROM pix_keys WHERE account_id = ?")
                .param(accountId).query(Integer.class).single();
        if (count >= MAX_KEYS)
            throw new ApiException(HttpStatus.UNPROCESSABLE_ENTITY, "KEY_LIMIT", "Maximum of " + MAX_KEYS + " keys per account");

        try {
            jdbc.sql("INSERT INTO pix_keys (id, account_id, key_type, key_value) VALUES (?, ?, ?, ?)")
                    .params(UUID.randomUUID(), accountId, type.name(), normalized)
                    .update();
        } catch (DuplicateKeyException e) {
            log.info("PIX key rejected, already taken type={} key={}", type, Mask.tail(normalized));
            throw new ApiException(HttpStatus.CONFLICT, "PIX_KEY_TAKEN", "PIX key already registered");
        }
        log.info("PIX key registered accountId={} type={} key={}", accountId, type, Mask.tail(normalized));
        return new Registered(type, normalized);
    }

    public List<Listed> list(UUID accountId) {
        if (jdbc.sql("SELECT count(*) FROM accounts WHERE id = ?").param(accountId).query(Integer.class).single() == 0)
            throw new ApiException(HttpStatus.NOT_FOUND, "ACCOUNT_NOT_FOUND", "Account not found");
        return jdbc.sql("SELECT key_type, key_value FROM pix_keys WHERE account_id = ? ORDER BY created_at, id")
                .param(accountId)
                .query((rs, n) -> new Listed(KeyType.valueOf(rs.getString(1)), Mask.tail(rs.getString(2))))
                .list();
    }

    public Resolved resolve(String raw) {
        // The caller does not know the key type: try every type whose normalizer accepts the raw value.
        var candidates = new ArrayList<String>();
        for (KeyType t : KeyType.values()) {
            try {
                String n = PixKeyNormalizer.normalize(t, raw);
                if (!candidates.contains(n)) candidates.add(n);
            } catch (IllegalArgumentException ignored) {
                // not a valid key of this type
            }
        }
        var rows = candidates.isEmpty()
                ? new ArrayList<Resolved>()
                : new ArrayList<>(jdbc.sql("SELECT a.id, a.holder_name FROM pix_keys k JOIN accounts a ON a.id = k.account_id "
                                + "WHERE k.key_value IN (:keys)")
                        .param("keys", candidates)
                        .query((rs, i) -> new Resolved(rs.getObject(1, UUID.class), mask(rs.getString(2))))
                        .list());
        if (rows.isEmpty()) {
            log.info("PIX key not found key={}", Mask.tail(raw));
            throw new ApiException(HttpStatus.NOT_FOUND, "PIX_KEY_NOT_FOUND", "PIX key not found");
        }
        if (rows.size() > 1) {
            log.warn("PIX key ambiguous key={} matches={}", Mask.tail(raw), rows.size());
            throw new ApiException(HttpStatus.UNPROCESSABLE_ENTITY, "AMBIGUOUS_KEY",
                    "Value matches more than one key type");
        }
        return rows.get(0);
    }

    /** "Ana Maria Souza" -> "Ana M. S." */
    static String mask(String name) {
        String[] parts = name.trim().split("\\s+");
        var sb = new StringBuilder(parts[0]);
        for (int i = 1; i < parts.length; i++) sb.append(' ').append(Character.toUpperCase(parts[i].charAt(0))).append('.');
        return sb.toString();
    }
}
