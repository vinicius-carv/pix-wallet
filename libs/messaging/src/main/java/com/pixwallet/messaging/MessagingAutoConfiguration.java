package com.pixwallet.messaging;

import com.pixwallet.messaging.inbox.Inbox;
import com.pixwallet.messaging.outbox.OutboxProperties;
import com.pixwallet.messaging.outbox.OutboxRelay;
import com.pixwallet.messaging.outbox.OutboxWriter;
import java.util.Map;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.json.JsonMapper;

@AutoConfiguration
@EnableScheduling
@EnableConfigurationProperties(OutboxProperties.class)
public class MessagingAutoConfiguration {

    @Bean
    OutboxWriter outboxWriter(JdbcClient jdbc, JsonMapper mapper) {
        return new OutboxWriter(jdbc, mapper);
    }

    @Bean
    Inbox inbox(JdbcClient jdbc) {
        return new Inbox(jdbc);
    }

    /** Producer derived from the service's Kafka config, with the delivery guarantees forced on. */
    @Bean
    KafkaTemplate<String, String> outboxKafkaTemplate(ProducerFactory<String, String> factory) {
        return new KafkaTemplate<>(factory.copyWithConfigurationOverride(
                Map.of(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true, ProducerConfig.ACKS_CONFIG, "all")));
    }

    @Bean
    OutboxRelay outboxRelay(
            JdbcClient jdbc,
            KafkaTemplate<String, String> outboxKafkaTemplate,
            PlatformTransactionManager txManager,
            JsonMapper mapper,
            OutboxProperties props) {
        return new OutboxRelay(jdbc, outboxKafkaTemplate, new TransactionTemplate(txManager), mapper, props);
    }
}
