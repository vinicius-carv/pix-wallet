package com.pixwallet.notifications.webhook;

import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;
import software.amazon.awssdk.services.sqs.SqsClient;

/** Moves due deliveries from the table onto the queue; the row lock and the send share one transaction. */
@Component
@ConditionalOnProperty(name = "webhooks.enabled", havingValue = "true", matchIfMissing = true)
class DeliveryDispatcher {

    private static final Logger log = LoggerFactory.getLogger(DeliveryDispatcher.class);

    private final DeliveryRepository repo;
    private final SqsClient sqs;
    private final WebhookQueues queues;
    private final TransactionTemplate tx;
    private final double requeueAfterSeconds;

    DeliveryDispatcher(DeliveryRepository repo, SqsClient sqs, WebhookQueues queues, TransactionTemplate tx,
                       @Value("${webhooks.requeue-after:5m}") java.time.Duration requeueAfter) {
        this.requeueAfterSeconds = requeueAfter.toMillis() / 1000.0;
        this.repo = repo;
        this.sqs = sqs;
        this.queues = queues;
        this.tx = tx;
    }

    @Scheduled(fixedDelay = 500)
    void dispatch() {
        try {
            // a failed send throws, rolling back markEnqueued: the rows are picked up again on the next tick
            tx.executeWithoutResult(s -> {
                for (UUID id : repo.lockDue(50, requeueAfterSeconds)) {
                    sqs.sendMessage(b -> b.queueUrl(queues.queueUrl()).messageBody(id.toString()));
                    repo.markEnqueued(id);
                }
            });
        } catch (RuntimeException e) {
            log.warn("webhook dispatch failed, retrying next tick: {}", e.toString());
        }
    }
}
