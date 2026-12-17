package com.pixwallet.ledger.messaging;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;
import tools.jackson.core.JacksonException;

@Configuration
class KafkaConfig {

    static final String COMMANDS = "ledger.commands";
    static final String EVENTS = "ledger.events";

    @Bean
    NewTopic ledgerEvents() {
        return TopicBuilder.name(EVENTS).partitions(6).replicas(1).build();
    }

    // Spring Kafka 4 defaults the DLT suffix to "-dlt"; the contract here is ".DLT" (resolver below).
    // The consumed topic and its DLT must exist with the same partition count: the recoverer keeps the partition.
    @Bean
    NewTopic ledgerCommands() {
        return TopicBuilder.name(COMMANDS).partitions(6).replicas(1).build();
    }

    @Bean
    NewTopic ledgerCommandsDlt() {
        return TopicBuilder.name(COMMANDS + ".DLT").partitions(6).replicas(1).build();
    }

    @Bean
    CommonErrorHandler errorHandler(@Qualifier("outboxKafkaTemplate") KafkaTemplate<String, String> template) {
        var handler = new DefaultErrorHandler(new DeadLetterPublishingRecoverer(
                template, (rec, ex) -> new TopicPartition(rec.topic() + ".DLT", rec.partition())), new FixedBackOff(1000L, 3));
        // poison messages can never succeed: skip the retries
        handler.addNotRetryableExceptions(IllegalArgumentException.class, JacksonException.class);
        return handler;
    }
}
