package com.pixwallet.payments.idempotency;

import tools.jackson.databind.JsonNode;

public record StoredResponse(int status, JsonNode body) {}
