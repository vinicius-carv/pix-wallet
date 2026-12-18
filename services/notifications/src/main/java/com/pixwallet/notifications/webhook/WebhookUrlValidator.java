package com.pixwallet.notifications.webhook;

import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.URI;
import java.net.UnknownHostException;
import java.util.Locale;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/** Guards against SSRF: merchants choose the URL we will POST to from inside our network. */
@Component
public class WebhookUrlValidator {

    static final int MAX_LENGTH = 2048;

    /** host -> addresses; injectable so unit tests do no DNS. */
    public interface Resolver {
        InetAddress[] resolve(String host) throws UnknownHostException;
    }

    private final boolean allowPrivateTargets;
    private final Resolver resolver;

    @Autowired
    public WebhookUrlValidator(@Value("${webhooks.allow-private-targets:false}") boolean allowPrivateTargets) {
        this(allowPrivateTargets, InetAddress::getAllByName);
    }

    public WebhookUrlValidator(boolean allowPrivateTargets, Resolver resolver) {
        this.allowPrivateTargets = allowPrivateTargets;
        this.resolver = resolver;
    }

    public boolean isValid(String url) {
        if (url == null || url.length() > MAX_LENGTH) return false;
        URI uri;
        try {
            uri = new URI(url);
        } catch (java.net.URISyntaxException e) {
            return false;
        }
        String scheme = uri.getScheme() == null ? "" : uri.getScheme().toLowerCase(Locale.ROOT);
        if (!uri.isAbsolute() || !(scheme.equals("http") || scheme.equals("https"))) return false;
        if (uri.getRawUserInfo() != null) return false;
        String host = uri.getHost();
        if (host == null || host.isBlank()) return false;
        if (allowPrivateTargets) return true;
        try {
            // shortcut: resolved once at PUT time; DeliveryWorker re-checks with blocksTarget before each attempt
            return !resolvesInternal(host);
        } catch (UnknownHostException e) {
            return false;
        }
    }

    /**
     * Send-time check against DNS rebinding. An unresolvable host is not "blocked": the HTTP call fails by itself.
     */
    public boolean blocksTarget(String url) {
        if (allowPrivateTargets) return false;
        try {
            return resolvesInternal(URI.create(url).getHost());
        } catch (UnknownHostException | RuntimeException e) {
            return false;
        }
    }

    private boolean resolvesInternal(String host) throws UnknownHostException {
        for (InetAddress a : resolver.resolve(host)) {
            if (isInternal(a)) return true;
        }
        return false;
    }

    private static boolean isInternal(InetAddress a) {
        if (a.isLoopbackAddress() || a.isSiteLocalAddress() || a.isLinkLocalAddress() || a.isAnyLocalAddress()
                || a.isMulticastAddress()) {
            return true;
        }
        byte[] b = a.getAddress();
        if (!(a instanceof Inet6Address v6)) return internalV4(b, 0);
        if ((b[0] & 0xFE) == 0xFC) return true; // fc00::/7 unique local
        // ::a.b.c.d and 64:ff9b::a.b.c.d carry an IPv4 address that a gateway may route to
        boolean nat64 = b[0] == 0 && b[1] == 0x64 && (b[2] & 0xFF) == 0xFF && (b[3] & 0xFF) == 0x9B
                && java.util.stream.IntStream.range(4, 12).allMatch(i -> b[i] == 0);
        if (v6.isIPv4CompatibleAddress() || nat64) {
            try {
                return isInternal(InetAddress.getByAddress(java.util.Arrays.copyOfRange(b, 12, 16)));
            } catch (UnknownHostException e) {
                return true; // cannot happen for 4 bytes; fail closed
            }
        }
        return false;
    }

    /** Ranges the java.net.InetAddress predicates miss: 0.0.0.0/8, 100.64.0.0/10 (CGNAT), 192.0.0.0/24. */
    private static boolean internalV4(byte[] b, int o) {
        int x = b[o] & 0xFF, y = b[o + 1] & 0xFF, z = b[o + 2] & 0xFF;
        return x == 0 || (x == 100 && (y & 0xC0) == 64) || (x == 192 && y == 0 && z == 0);
    }
}
