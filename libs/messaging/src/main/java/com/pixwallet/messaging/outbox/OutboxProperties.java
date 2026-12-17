package com.pixwallet.messaging.outbox;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("outbox.relay")
public record OutboxProperties(Duration interval, Boolean enabled) {
    public OutboxProperties {
        if (interval == null) interval = Duration.ofMillis(200);
        if (enabled == null) enabled = true;
    }
}
