package com.pixwallet.notifications.webhook;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpConnectTimeoutException;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.Message;

/** Takes delivery ids off the queue and makes the signed POST, one transaction per message. */
@Component
@ConditionalOnProperty(name = "webhooks.enabled", havingValue = "true", matchIfMissing = true)
class DeliveryWorker {

    private static final Logger log = LoggerFactory.getLogger(DeliveryWorker.class);
    private static final int THREADS = 4;
    private static final int MAX_ERROR = 200;

    private final DeliveryRepository repo;
    private final WebhookEndpointService endpoints;
    private final WebhookUrlValidator validator;
    private final SqsClient sqs;
    private final WebhookQueues queues;
    private final TransactionTemplate tx;
    private final Duration backoffBase;
    private final Duration backoffCap;
    private final Duration giveUpAfter;
    private final int pollWaitSeconds;

    private final ExecutorService pool = Executors.newFixedThreadPool(THREADS);
    private final Semaphore free = new Semaphore(THREADS);
    private final HttpClient http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofSeconds(2)).followRedirects(HttpClient.Redirect.NEVER).build();

    DeliveryWorker(DeliveryRepository repo, WebhookEndpointService endpoints, WebhookUrlValidator validator,
                   SqsClient sqs, WebhookQueues queues, TransactionTemplate tx,
                   @Value("${webhooks.backoff-base:30s}") Duration backoffBase,
                   @Value("${webhooks.backoff-cap:1h}") Duration backoffCap,
                   @Value("${webhooks.give-up-after:24h}") Duration giveUpAfter,
                   @Value("${webhooks.poll-wait:1s}") Duration pollWait) {
        this.repo = repo;
        this.endpoints = endpoints;
        this.validator = validator;
        this.sqs = sqs;
        this.queues = queues;
        this.tx = tx;
        this.backoffBase = backoffBase;
        this.backoffCap = backoffCap;
        this.giveUpAfter = giveUpAfter;
        this.pollWaitSeconds = (int) Math.min(20, pollWait.toSeconds());
    }

    @PreDestroy
    void shutdown() throws InterruptedException {
        pool.shutdown();
        pool.awaitTermination(10, TimeUnit.SECONDS); // unfinished messages are redelivered anyway
    }

    @Scheduled(fixedDelay = 100)
    void poll() {
        int room = free.availablePermits(); // a hanging endpoint occupies a thread, never the polling loop
        if (room == 0) return;
        List<Message> messages;
        try {
            messages = sqs.receiveMessage(b -> b.queueUrl(queues.queueUrl()).maxNumberOfMessages(Math.min(10, room))
                    .waitTimeSeconds(pollWaitSeconds).visibilityTimeout(30)).messages();
        } catch (RuntimeException e) {
            log.warn("webhook queue receive failed: {}", e.toString());
            return;
        }
        for (Message m : messages) {
            free.acquireUninterruptibly();
            pool.execute(() -> {
                try {
                    handle(m);
                } finally {
                    free.release();
                }
            });
        }
    }

    private void handle(Message m) {
        try {
            UUID id = UUID.fromString(m.body());
            boolean busy = tx.execute(s -> attempt(id));
            if (busy) {
                // the dispatcher has not committed yet, or a duplicate is mid-attempt: look again shortly
                sqs.changeMessageVisibility(b -> b.queueUrl(queues.queueUrl()).receiptHandle(m.receiptHandle())
                        .visibilityTimeout(2));
                return;
            }
            // only after the commit: a crash before this leaves the message to be redelivered
            sqs.deleteMessage(b -> b.queueUrl(queues.queueUrl()).receiptHandle(m.receiptHandle()));
        } catch (RuntimeException e) {
            // visibility timeout expires and SQS redelivers; after maxReceiveCount it lands in the DLQ
            log.warn("webhook delivery attempt failed, message left for redelivery: {}", e.toString());
        }
    }

    // shortcut: holds the row lock during the HTTP call (≤7 s); use a lease column if attempts get slow or numerous
    /** @return true when the row is still waiting but locked by someone else */
    private boolean attempt(UUID id) {
        var delivery = repo.lockForAttempt(id).orElse(null);
        if (delivery == null) return repo.isPendingAndDue(id); // else delivered, dead, discarded or not due: drop it
        var endpoint = endpoints.find(delivery.merchantAccountId()).orElse(null);
        if (endpoint == null) {
            repo.markDiscarded(id);
            return false;
        }
        Integer status = null;
        String error = null;
        if (validator.blocksTarget(endpoint.url())) {
            error = "blocked target";
        } else {
            try {
                // shortcut: HttpClient resolves the host again on connect, so a rebind between the check and the connect is
                // not caught; pinning the resolved IP needs a custom connector
                long t = Instant.now().getEpochSecond();
                var request = HttpRequest.newBuilder(URI.create(endpoint.url())).timeout(Duration.ofSeconds(5))
                        .header("Content-Type", "application/json")
                        .header("X-Delivery-Id", id.toString())
                        .header("X-Event-Type", delivery.eventType())
                        .header("X-Signature", WebhookSigner.sign(endpoint.secret(), t, delivery.body()))
                        .POST(HttpRequest.BodyPublishers.ofString(delivery.body())).build();
                // request.timeout() ends at the response headers; get() bounds headers plus a trickling body
                var call = http.sendAsync(request, HttpResponse.BodyHandlers.discarding());
                try {
                    status = call.get(5, TimeUnit.SECONDS).statusCode();
                } catch (TimeoutException e) {
                    call.cancel(true);
                    throw new HttpTimeoutException("total time exceeded");
                } catch (ExecutionException e) {
                    if (e.getCause() instanceof java.io.IOException io) throw io;
                    throw new IllegalStateException(e.getCause());
                }
                if (status >= 200 && status < 300) {
                    repo.recordSuccess(id, status);
                    return false;
                }
                error = "HTTP " + status;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("interrupted", e);
            } catch (HttpConnectTimeoutException e) {
                error = "timeout: connect";
            } catch (HttpTimeoutException e) {
                error = "timeout: no response in 5s";
            } catch (java.io.IOException | RuntimeException e) {
                error = e.getClass().getSimpleName(); // messages can carry the URL, which may hold a token
            }
        }
        int n = delivery.attempts() + 1;
        double delaySeconds = Math.min(backoffBase.toMillis() * Math.pow(2, n - 1), backoffCap.toMillis()) / 1000.0;
        String state = repo.recordFailure(id, status, truncate(error), delaySeconds, giveUpAfter.toMillis() / 1000.0);
        if ("DEAD".equals(state)) {
            // inside the transaction: if the commit then fails the id may be sent twice, never lost
            sqs.sendMessage(b -> b.queueUrl(queues.dlqUrl()).messageBody(id.toString()));
            log.warn("webhook delivery gave up id={} attempts={}", id, n);
        }
        return false;
    }

    private static String truncate(String s) {
        return s.length() <= MAX_ERROR ? s : s.substring(0, MAX_ERROR);
    }
}
