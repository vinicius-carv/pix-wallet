package com.pixwallet.notifications.webhook;

public record WebhookQueues(String queueUrl, String dlqUrl) {}
