package com.pixwallet.payments.saga;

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
public class KafkaConfig {

    public static final String LEDGER_COMMANDS = "ledger.commands";
    public static final String LEDGER_EVENTS = "ledger.events";
    public static final String PAYMENTS_EVENTS = "payments.events";
    public static final String FRAUD_COMMANDS = "fraud.commands";
    public static final String FRAUD_EVENTS = "fraud.events";

    @Bean
    NewTopic ledgerCommands() {
        return TopicBuilder.name(LEDGER_COMMANDS).partitions(6).replicas(1).build();
    }

    @Bean
    NewTopic paymentsEvents() {
        return TopicBuilder.name(PAYMENTS_EVENTS).partitions(6).replicas(1).build();
    }

    // Same declaration as the ledger's: the consumed topic and its DLT need the same partition count,
    // because the recoverer keeps the partition. Spring Kafka 4's default DLT suffix is "-dlt"; ours is ".DLT".
    @Bean
    NewTopic ledgerEvents() {
        return TopicBuilder.name(LEDGER_EVENTS).partitions(6).replicas(1).build();
    }

    @Bean
    NewTopic ledgerEventsDlt() {
        return TopicBuilder.name(LEDGER_EVENTS + ".DLT").partitions(6).replicas(1).build();
    }

    // Same declarations as the fraud service's, so whichever starts first creates them.
    @Bean
    NewTopic fraudCommands() {
        return TopicBuilder.name(FRAUD_COMMANDS).partitions(6).replicas(1).build();
    }

    @Bean
    NewTopic fraudEvents() {
        return TopicBuilder.name(FRAUD_EVENTS).partitions(6).replicas(1).build();
    }

    @Bean
    NewTopic fraudEventsDlt() {
        return TopicBuilder.name(FRAUD_EVENTS + ".DLT").partitions(6).replicas(1).build();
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
