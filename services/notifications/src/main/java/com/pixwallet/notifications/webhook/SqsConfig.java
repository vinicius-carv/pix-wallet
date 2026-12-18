package com.pixwallet.notifications.webhook;

import java.net.URI;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.QueueAttributeName;

/** Webhook delivery plumbing; {@code webhooks.enabled=false} switches the whole thing off (tests). */
@Configuration
@EnableScheduling
@ConditionalOnProperty(name = "webhooks.enabled", havingValue = "true", matchIfMissing = true)
class SqsConfig {

    static final int MAX_RECEIVE_COUNT = 5;

    @Bean
    SqsClient sqsClient(@Value("${aws.sqs.endpoint:}") String endpoint) {
        var builder = SqsClient.builder().httpClientBuilder(UrlConnectionHttpClient.builder());
        if (!endpoint.isBlank()) { // emulator (ElasticMQ): dummy credentials; unset means real AWS and its default chain
            builder.endpointOverride(URI.create(endpoint)).region(Region.US_EAST_1)
                    .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create("local", "local")));
        }
        return builder.build();
    }

    /** createQueue is idempotent: both queues exist after startup, the main one redriving to the DLQ. */
    @Bean
    WebhookQueues webhookQueues(SqsClient sqs, @Value("${webhooks.queue:webhook-deliveries}") String queue,
                                @Value("${webhooks.dlq:webhook-deliveries-dlq}") String dlq) {
        String dlqUrl = sqs.createQueue(b -> b.queueName(dlq)).queueUrl();
        String dlqArn = sqs.getQueueAttributes(b -> b.queueUrl(dlqUrl).attributeNames(QueueAttributeName.QUEUE_ARN))
                .attributes().get(QueueAttributeName.QUEUE_ARN);
        String redrive = "{\"deadLetterTargetArn\":\"" + dlqArn + "\",\"maxReceiveCount\":\"" + MAX_RECEIVE_COUNT + "\"}";
        String queueUrl = sqs.createQueue(b -> b.queueName(queue)
                .attributes(java.util.Map.of(QueueAttributeName.REDRIVE_POLICY, redrive))).queueUrl();
        return new WebhookQueues(queueUrl, dlqUrl);
    }
}
