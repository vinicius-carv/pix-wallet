package com.pixwallet.payments.charge;

import java.nio.charset.StandardCharsets;
import java.text.Normalizer;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Pattern;

/** PIX-style BR Code (EMV MPM TLV) encoder and strict parser for untrusted "copia e cola" text. */
public final class BrCode {
    static final String GUI = "br.gov.bcb.pix";
    static final String URL_PREFIX = "pix.pixwallet.local/c/";
    private static final int MAX_LENGTH = 512;
    private static final Pattern AMOUNT = Pattern.compile("\\d{1,12}\\.\\d{2}");
    private static final Pattern UUID_RE =
            Pattern.compile("[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}");

    private BrCode() {}

    public record Parsed(UUID chargeId, long amountCents) {}

    public static class InvalidBrCodeException extends RuntimeException {
        public InvalidBrCodeException(String reason) {
            super(reason);
        }
    }

    public static String encode(UUID chargeId, long amountCents, String merchantName, String city) {
        if (amountCents < 0) throw new IllegalArgumentException("negative amount");
        String amount = (amountCents / 100) + "." + String.format(Locale.ROOT, "%02d", amountCents % 100);
        String account = tlv("00", GUI) + tlv("25", URL_PREFIX + chargeId);
        String body = tlv("00", "01") + tlv("01", "12") + tlv("26", account) + tlv("52", "0000")
                + tlv("53", "986") + tlv("54", amount) + tlv("58", "BR")
                + tlv("59", clean(merchantName, 25, "LOJISTA")) + tlv("60", clean(city, 15, "SAO PAULO"))
                + tlv("62", tlv("05", "***")) + "6304";
        return body + String.format(Locale.ROOT, "%04X", Crc16.ccittFalse(body.getBytes(StandardCharsets.US_ASCII)));
    }

    public static Parsed parse(String input) {
        if (input == null) throw new InvalidBrCodeException("empty");
        String p = input.strip();
        if (p.length() > MAX_LENGTH) throw new InvalidBrCodeException("too long");
        for (int i = 0; i < p.length(); i++) {
            if (p.charAt(i) < 0x20 || p.charAt(i) > 0x7E) throw new InvalidBrCodeException("invalid characters");
        }
        if (p.length() < 8 || !p.regionMatches(p.length() - 8, "6304", 0, 4)) {
            throw new InvalidBrCodeException("missing CRC");
        }
        String expected = String.format(Locale.ROOT, "%04X",
                Crc16.ccittFalse(p.substring(0, p.length() - 4).getBytes(StandardCharsets.US_ASCII)));
        if (!expected.equals(p.substring(p.length() - 4))) throw new InvalidBrCodeException("CRC mismatch");

        Map<String, String> top = fields(p);
        for (String id : new String[] {"00", "26", "54", "63"}) {
            if (!top.containsKey(id)) throw new InvalidBrCodeException("missing field " + id);
        }
        Map<String, String> account = fields(top.get("26"));
        if (!GUI.equals(account.get("00"))) throw new InvalidBrCodeException("bad GUI");
        String url = account.get("25");
        if (url == null || !url.startsWith(URL_PREFIX)) throw new InvalidBrCodeException("bad charge URL");
        String id = url.substring(URL_PREFIX.length());
        if (!UUID_RE.matcher(id).matches()) throw new InvalidBrCodeException("bad charge id");
        String amount = top.get("54");
        if (!AMOUNT.matcher(amount).matches()) throw new InvalidBrCodeException("bad amount");
        long cents = Long.parseLong(amount.replace(".", ""));
        return new Parsed(UUID.fromString(id), cents);
    }

    /** Strict TLV walk; rejects truncated/non-digit headers, duplicates, and a CRC field that is not last. */
    private static Map<String, String> fields(String s) {
        Map<String, String> out = new HashMap<>();
        int pos = 0;
        while (pos < s.length()) {
            if (pos + 4 > s.length()) throw new InvalidBrCodeException("truncated TLV");
            String id = s.substring(pos, pos + 2);
            String len = s.substring(pos + 2, pos + 4);
            if (!digits(id) || !digits(len)) throw new InvalidBrCodeException("non-digit TLV header");
            int n = Integer.parseInt(len);
            if (n == 0) throw new InvalidBrCodeException("empty TLV value");
            int end = pos + 4 + n;
            if (end > s.length()) throw new InvalidBrCodeException("TLV length out of range");
            if (out.put(id, s.substring(pos + 4, end)) != null) throw new InvalidBrCodeException("duplicate field");
            if (id.equals("63") && end != s.length()) throw new InvalidBrCodeException("CRC not last");
            pos = end;
        }
        return out;
    }

    private static boolean digits(String s) {
        return s.chars().allMatch(c -> c >= '0' && c <= '9');
    }

    private static String tlv(String id, String value) {
        return id + String.format(Locale.ROOT, "%02d", value.length()) + value;
    }

    private static String clean(String s, int max, String fallback) {
        String n = Normalizer.normalize(s, Normalizer.Form.NFD).replaceAll("\\p{M}", "")
                .toUpperCase(Locale.ROOT).replaceAll("[^A-Z0-9 ]", "").strip();
        if (n.isEmpty()) return fallback;
        return n.length() > max ? n.substring(0, max) : n;
    }
}
