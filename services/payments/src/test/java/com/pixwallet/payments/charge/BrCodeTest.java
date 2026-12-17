package com.pixwallet.payments.charge;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.zxing.BinaryBitmap;
import com.google.zxing.MultiFormatReader;
import com.google.zxing.client.j2se.BufferedImageLuminanceSource;
import com.google.zxing.common.HybridBinarizer;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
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
        return p + String.format("%04X", Crc16.ccittFalse(p.getBytes(StandardCharsets.US_ASCII)));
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
        String badUrl = p.substring(0, p.length() - 8).replace("pix.pixwallet.local", "pix.evil.example.com");
        // lengths changed, so fix 26/25 lengths by building from scratch is unnecessary: any change must be rejected
        assertThatThrownBy(() -> BrCode.parse(withCrc(badUrl))).isInstanceOf(BrCode.InvalidBrCodeException.class);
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
