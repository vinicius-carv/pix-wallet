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
import org.springframework.util.backoff.FixedBackOff;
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
        var handler = new DefaultErrorHandler(new DeadLetterPublishingRecoverer(
                template, (rec, ex) -> new TopicPartition(rec.topic() + ".DLT", rec.partition())), new FixedBackOff(1000L, 3));
        // poison messages can never succeed: skip the retries
        handler.addNotRetryableExceptions(IllegalArgumentException.class, JacksonException.class);
        return handler;
    }
}
