package com.pixwallet.notifications;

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
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.util.backoff.ExponentialBackOff;
import tools.jackson.core.JacksonException;

@Configuration
public class KafkaConfig {

    public static final String PAYMENTS_EVENTS = "payments.events";

    // Same declarations as payments': whichever starts first creates them. The DLT needs the same partition
    // count because the recoverer keeps the partition. Our DLT suffix is ".DLT" (Spring Kafka 4 defaults to "-dlt").
    @Bean
    NewTopic paymentsEvents() {
        return TopicBuilder.name(PAYMENTS_EVENTS).partitions(6).replicas(1).build();
    }

    @Bean
    NewTopic paymentsEventsDlt() {
        return TopicBuilder.name(PAYMENTS_EVENTS + ".DLT").partitions(6).replicas(1).build();
    }

    @Bean
    CommonErrorHandler errorHandler(@Qualifier("outboxKafkaTemplate") KafkaTemplate<String, String> template) {
        // transient failures (DB down) retry until recovery, never DLT: nothing re-emits these events, and a dropped
        // one is a lost merchant webhook. ExponentialBackOff has no max elapsed time unless one is set.
        var backOff = new ExponentialBackOff(1000L, 2.0);
        backOff.setMaxInterval(30_000L);
        var handler = new DefaultErrorHandler(new DeadLetterPublishingRecoverer(
                template, (rec, ex) -> new TopicPartition(rec.topic() + ".DLT", rec.partition())), backOff);
        // poison messages can never succeed: straight to the DLT
        handler.addNotRetryableExceptions(IllegalArgumentException.class, JacksonException.class,
                DataIntegrityViolationException.class);
        return handler;
    }
}
