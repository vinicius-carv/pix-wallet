package com.pixwallet.notifications.webhook;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.InetAddress;
import java.net.UnknownHostException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class WebhookUrlValidatorTest {

    /** No DNS: example.com and localhost are fixed, anything else must be an IP literal. */
    private static InetAddress[] resolve(String host) throws UnknownHostException {
        return switch (host) {
            case "example.com" -> new InetAddress[] {InetAddress.getByAddress(new byte[] {93, (byte) 184, (byte) 215, 14})};
            case "localhost" -> new InetAddress[] {InetAddress.getByAddress(new byte[] {127, 0, 0, 1})};
            case "nowhere.invalid" -> throw new UnknownHostException(host);
            default -> InetAddress.getAllByName(host);
        };
    }

    private final WebhookUrlValidator strict = new WebhookUrlValidator(false, WebhookUrlValidatorTest::resolve);
    private final WebhookUrlValidator lax = new WebhookUrlValidator(true, WebhookUrlValidatorTest::resolve);

    @ParameterizedTest
    @ValueSource(strings = {
            "http://127.0.0.1/x",
            "http://169.254.169.254/latest",
            "http://localhost:8080/",
            "http://10.1.2.3/x",
            "http://192.168.0.5/x",
            "http://0.0.0.0/x",
            "http://[::1]/x",
            "http://[fd00::1]/x",
            "http://224.0.0.1/x",
            "http://100.64.0.1/x",
            "http://100.127.255.255/x",
            "http://0.1.2.3/x",
            "http://192.0.0.8/x",
            "http://[::7f00:1]/x",
            "http://[::a00:1]/x",
            "http://[64:ff9b::7f00:1]/x",
            "http://[64:ff9b::a9fe:a9fe]/x",
            "ftp://example.com",
            "https://user:pw@example.com",
            "https://nowhere.invalid/x",
            "/relative/path",
            "https:///nohost",
            "not a url",
    })
    void rejectedWhenPrivateTargetsDisallowed(String url) {
        assertThat(strict.isValid(url)).as(url).isFalse();
    }

    @Test
    void urlOf2049CharsIsRejectedAnd2048Accepted() {
        String base = "https://example.com/";
        assertThat(strict.isValid(base + "a".repeat(2049 - base.length()))).isFalse();
        assertThat(strict.isValid(base + "a".repeat(2048 - base.length()))).isTrue();
        assertThat(strict.isValid(null)).isFalse();
    }

    @Test
    void addressesJustOutsideTheBlockedRangesAreAccepted() {
        assertThat(strict.isValid("http://100.63.255.255/x")).isTrue();
        assertThat(strict.isValid("http://100.128.0.1/x")).isTrue();
        assertThat(strict.isValid("http://192.0.1.1/x")).isTrue();
        assertThat(strict.isValid("http://[64:ff9b::5db8:d70e]/x")).isTrue(); // NAT64 of 93.184.215.14
    }

    @Test
    void blocksTargetOnlyWhenStrictAndResolvingInternal() {
        assertThat(strict.blocksTarget("http://localhost:8080/x")).isTrue();
        assertThat(strict.blocksTarget("https://example.com/x")).isFalse();
        assertThat(strict.blocksTarget("https://nowhere.invalid/x")).isFalse(); // the send fails on its own
        assertThat(lax.blocksTarget("http://localhost:8080/x")).isFalse();
    }

    @Test
    void publicHostIsAccepted() {
        assertThat(strict.isValid("https://example.com/hook")).isTrue();
        assertThat(strict.isValid("HTTP://example.com:8443/hook?x=1")).isTrue();
    }

    @Test
    void localTargetsAcceptedWhenFlagIsOn() {
        assertThat(lax.isValid("http://localhost:9000/x")).isTrue();
        assertThat(lax.isValid("ftp://localhost/x")).isFalse(); // structure is still checked
        assertThat(lax.isValid("http://user:pw@localhost/x")).isFalse();
    }
}
