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
            // shortcut: resolved once at PUT time, a DNS rebind to a private IP later is not caught; pin the IP at send time if this goes public
            for (InetAddress a : resolver.resolve(host)) {
                if (isInternal(a)) return false;
            }
            return true;
        } catch (UnknownHostException e) {
            return false;
        }
    }

    private static boolean isInternal(InetAddress a) {
        return a.isLoopbackAddress() || a.isSiteLocalAddress() || a.isLinkLocalAddress() || a.isAnyLocalAddress()
                || a.isMulticastAddress()
                || (a instanceof Inet6Address && (a.getAddress()[0] & 0xFE) == 0xFC); // fc00::/7 unique local
    }
}
