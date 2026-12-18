package com.pixwallet.accounts.pixkey;

import com.pixwallet.accounts.account.Cpf;
import java.util.UUID;

public final class PixKeyNormalizer {
    private PixKeyNormalizer() {}

    /** @throws IllegalArgumentException when the value cannot be a key of this type */
    public static String normalize(KeyType type, String raw) {
        if (raw == null) throw new IllegalArgumentException("value is required");
        if (raw.chars().anyMatch(Character::isISOControl)) throw new IllegalArgumentException("control characters");
        return switch (type) {
            case EMAIL -> {
                String e = raw.trim().toLowerCase();
                if (!e.matches("[^@\\s]+@[^@\\s]+")) throw new IllegalArgumentException("invalid email");
                yield e;
            }
            case PHONE -> {
                String d = Cpf.digits(raw);
                if (d.length() == 13 && d.startsWith("55")) yield "+" + d;
                if (d.length() == 11) yield "+55" + d;
                throw new IllegalArgumentException("invalid phone");
            }
            case CPF -> {
                String d = Cpf.digits(raw);
                if (d.length() != 11) throw new IllegalArgumentException("invalid cpf");
                yield d;
            }
            case RANDOM -> {
                try {
                    yield UUID.fromString(raw.trim()).toString();
                } catch (IllegalArgumentException e) {
                    throw new IllegalArgumentException("invalid random key");
                }
            }
        };
    }
}
