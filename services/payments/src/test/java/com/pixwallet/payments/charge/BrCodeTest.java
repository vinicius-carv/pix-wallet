package com.pixwallet.payments.charge;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.zxing.BinaryBitmap;
import com.google.zxing.MultiFormatReader;
import com.google.zxing.client.j2se.BufferedImageLuminanceSource;
import com.google.zxing.common.HybridBinarizer;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Locale;
import java.util.Random;
import java.util.UUID;
import javax.imageio.ImageIO;
import org.junit.jupiter.api.Test;

class BrCodeTest {
    private static final UUID ID = UUID.fromString("11111111-2222-3333-4444-555555555555");

    private static String valid() {
        return BrCode.encode(ID, 12_345, "Padaria Pão Bom", "São Paulo");
    }

    private static String withCrc(String body) {
        String p = body + "6304";
        return p + String.format(Locale.ROOT, "%04X", Crc16.ccittFalse(p.getBytes(StandardCharsets.US_ASCII)));
    }

    private static String tlv(String id, String v) {
        return id + String.format(Locale.ROOT, "%02d", v.length()) + v;
    }

    private static String acct(String gui, String url) {
        return tlv("26", tlv("00", gui) + tlv("25", url));
    }

    private static final String ACCT = acct("br.gov.bcb.pix", "pix.pixwallet.local/c/" + ID);

    /** Top-level body from raw field strings, with a correct trailing CRC. */
    private static String build(String... fields) {
        return withCrc(String.join("", fields));
    }

    private static String withAmount(String amount) {
        return build(tlv("00", "01"), ACCT, tlv("54", amount));
    }

    private static void invalid(String payload) {
        assertThatThrownBy(() -> BrCode.parse(payload)).isInstanceOf(BrCode.InvalidBrCodeException.class);
    }

    private static void invalid(String payload, String reason) {
        assertThatThrownBy(() -> BrCode.parse(payload))
                .isInstanceOf(BrCode.InvalidBrCodeException.class)
                .hasMessageContaining(reason);
    }

    @Test
    void emptyNameAndCityFallBack() {
        String p = BrCode.encode(ID, 100, "\u65e5\u672c@@@", "@@");
        assertThat(p).contains("5907LOJISTA", "6009SAO PAULO");
        assertThat(BrCode.parse(p).chargeId()).isEqualTo(ID);
    }

    @Test
    void sanityOfHelpers() {
        assertThat(BrCode.parse(withAmount("1.00")).amountCents()).isEqualTo(100);
    }

    @Test
    void rejectsBadUrl() {
        invalid(build(tlv("00", "01"), acct("br.gov.bcb.pix", "pix.evil.example.com/c/" + ID), tlv("54", "1.00")));
        invalid(build(tlv("00", "01"), acct("br.gov.bcb.pix", "pix.pixwallet.local/c/" + ID + "/extra"), tlv("54", "1.00")));
        invalid(build(tlv("00", "01"), acct("br.gov.bcb.pix", "pix.pixwallet.local/c/not-a-uuid"), tlv("54", "1.00")));
        invalid(build(tlv("00", "01"), acct("br.gov.bcb.pix", "pix.pixwallet.local/c/"), tlv("54", "1.00")));
    }

    @Test
    void rejectsMissingMandatoryFields() {
        invalid(build(ACCT, tlv("54", "1.00")), "missing field 00");
        invalid(build(tlv("00", "01"), tlv("54", "1.00")), "missing field 26");
        invalid(build(tlv("00", "01"), ACCT), "missing field 54");
        // field 59 (LEN 10) swallows AB + the 6304xxxx tail, so 63 is never stored although the CRC is valid
        invalid(withCrc(tlv("00", "01") + ACCT + tlv("54", "1.00") + "5910AB"), "missing field 63");
        // no 6304 tail at all is reported as a missing CRC
        invalid(tlv("00", "01") + ACCT + tlv("54", "1.00"), "missing CRC");
    }

    @Test
    void rejectsStructuralProblems() {
        String ok = tlv("00", "01") + ACCT + tlv("54", "1.00");
        invalid(withCrc(ok + tlv("63", "ABCD")));                      // duplicate 63, first not last
    }

    @Test
    void rejectsTlvHeaderProblems() {
        String ok = tlv("00", "01") + ACCT + tlv("54", "1.00");
        invalid(build(ok, "5800"), "empty TLV");                                    // LEN 00
        invalid(build(ok, "AB02XY"), "non-digit");                                  // non-digit ID
        invalid(build(ok, "580X"), "non-digit");                                    // non-digit LEN
        invalid(build(ok, "9999"), "length out of range");
        invalid(build(ok, "5899BR"), "length out of range");           // overruns before 6304
        invalid(build(ok, "5808ab"), "truncated TLV");                 // value swallows 6304 + 2 CRC chars, 2 left
    }

    @Test
    void rejectsMalformedNestedAccount() {
        String pre = tlv("00", "01");
        invalid(build(pre, tlv("26", "00"), tlv("54", "1.00")));
        invalid(build(pre, tlv("26", "0014br.gov.bcb.pix" + "2599"), tlv("54", "1.00")));
        invalid(build(pre, tlv("26", tlv("00", "br.gov.bcb.pix")), tlv("54", "1.00")));
        invalid(build(pre, tlv("26", tlv("25", "pix.pixwallet.local/c/" + ID)), tlv("54", "1.00")));
        invalid(build(pre, tlv("26", "ZZ04abcd"), tlv("54", "1.00")));
    }

    @Test
    void rejectsBadAmounts() {
        for (String a : List.of("99999999999999.99", "9999999999999.99", "+1.00", "-1.00", "1.234", "1.0", "1", ".50", "1,00", "")) {
            invalid(withAmount(a));
        }
        assertThat(BrCode.parse(withAmount("999999999999.99")).amountCents()).isEqualTo(99_999_999_999_999L);
    }

    @Test
    void fuzzTlvLayerWithValidCrc() {
        String p = valid();
        String body = p.substring(0, p.length() - 8);
        Random r = new Random(7);
        String alphabet = "0123456789ABCDEFxyz.*/- ";
        for (int n = 0; n < 2_000; n++) {
            StringBuilder sb = new StringBuilder(body);
            for (int k = 0, ops = 1 + r.nextInt(3); k < ops && sb.length() > 0; k++) {
                int pos = r.nextInt(sb.length());
                switch (r.nextInt(3)) {
                    case 0 -> sb.setCharAt(pos, alphabet.charAt(r.nextInt(alphabet.length())));
                    case 1 -> sb.deleteCharAt(pos);
                    default -> sb.insert(pos, alphabet.charAt(r.nextInt(alphabet.length())));
                }
            }
            try {
                BrCode.Parsed parsed = BrCode.parse(withCrc(sb.toString()));
                assertThat(parsed.chargeId()).isNotNull();
                assertThat(parsed.amountCents()).isBetween(0L, 99_999_999_999_999L);
            } catch (BrCode.InvalidBrCodeException expected) {
                // fine
            }
        }
    }

    @Test
    void roundTrip() {
        String p = valid();
        BrCode.Parsed parsed = BrCode.parse(p);
        assertThat(parsed.chargeId()).isEqualTo(ID);
        assertThat(parsed.amountCents()).isEqualTo(12_345);
        assertThat(p).contains("5406123.45", "5915PADARIA PAO BOM", "6009SAO PAULO");
        assertThat(p).matches(".*6304[0-9A-F]{4}");
        assertThat(BrCode.parse("  " + p + "\n").chargeId()).isEqualTo(ID);
    }

    @Test
    void rejectsTampering() {
        String p = valid();
        int i = p.indexOf("123.45") + 1;
        String flipped = p.substring(0, i) + "9" + p.substring(i + 1);
        assertThatThrownBy(() -> BrCode.parse(flipped)).isInstanceOf(BrCode.InvalidBrCodeException.class);
        assertThatThrownBy(() -> BrCode.parse(p.substring(0, p.length() - 4)))
                .isInstanceOf(BrCode.InvalidBrCodeException.class);
        assertThatThrownBy(() -> BrCode.parse("hello")).isInstanceOf(BrCode.InvalidBrCodeException.class);
        String body = p.substring(0, p.length() - 8).replace("br.gov.bcb.pix", "br.gov.bcb.pax");
        assertThatThrownBy(() -> BrCode.parse(withCrc(body))).isInstanceOf(BrCode.InvalidBrCodeException.class);
        assertThatThrownBy(() -> BrCode.parse("x".repeat(513))).isInstanceOf(BrCode.InvalidBrCodeException.class);
        assertThatThrownBy(() -> BrCode.parse(null)).isInstanceOf(BrCode.InvalidBrCodeException.class);
    }

    @Test
    void rejectsMissingAmountAndMandatory() {
        String p = valid();
        String noAmount = p.substring(0, p.length() - 8).replace("5406123.45", "");
        assertThatThrownBy(() -> BrCode.parse(withCrc(noAmount))).isInstanceOf(BrCode.InvalidBrCodeException.class);
        String badAmount = p.substring(0, p.length() - 8).replace("5406123.45", "5406123.4x");
        assertThatThrownBy(() -> BrCode.parse(withCrc(badAmount))).isInstanceOf(BrCode.InvalidBrCodeException.class);
    }

    @Test
    void longNameTruncated() {
        String p = BrCode.encode(ID, 100, "A".repeat(40), "B".repeat(40));
        assertThat(p).contains("5925" + "A".repeat(25) + "6015" + "B".repeat(15));
    }

    @Test
    void qrDecodes() throws Exception {
        String p = valid();
        var img = ImageIO.read(new ByteArrayInputStream(QrImage.png(p, 300)));
        var bitmap = new BinaryBitmap(new HybridBinarizer(new BufferedImageLuminanceSource(img)));
        assertThat(new MultiFormatReader().decode(bitmap).getText()).isEqualTo(p);
    }

    @Test
    void fuzzOnlyThrowsInvalidBrCode() {
        String p = valid();
        Random r = new Random(42);
        String alphabet = "0123456789ABCDEFxyz.* \u00e3";
        for (int n = 0; n < 1_000; n++) {
            StringBuilder sb = new StringBuilder(p);
            int ops = 1 + r.nextInt(3);
            for (int k = 0; k < ops && sb.length() > 0; k++) {
                int pos = r.nextInt(sb.length());
                switch (r.nextInt(3)) {
                    case 0 -> sb.setCharAt(pos, alphabet.charAt(r.nextInt(alphabet.length())));
                    case 1 -> sb.deleteCharAt(pos);
                    default -> sb.insert(pos, alphabet.charAt(r.nextInt(alphabet.length())));
                }
            }
            String m = sb.toString();
            try {
                BrCode.Parsed parsed = BrCode.parse(m);
                assertThat(m.strip()).isEqualTo(p);
                assertThat(parsed.chargeId()).isEqualTo(ID);
                assertThat(parsed.amountCents()).isEqualTo(12_345);
            } catch (BrCode.InvalidBrCodeException expected) {
                // fine
            }
        }
    }
}
