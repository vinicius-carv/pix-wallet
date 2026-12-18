package com.pixwallet.payments.transfer;

import com.pixwallet.payments.idempotency.StoredResponse;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;
import tools.jackson.databind.json.JsonMapper;

@RestController
class TransferController {

    private final TransferService service;
    private final TransferRepository transfers;
    private final JsonMapper mapper;

    TransferController(TransferService service, TransferRepository transfers, JsonMapper mapper) {
        this.service = service;
        this.transfers = transfers;
        this.mapper = mapper;
    }

    @PostMapping("/transfers")
    ResponseEntity<JsonNode> transfer(@RequestHeader(name = "Idempotency-Key", required = false) String key,
                                      @RequestBody JsonNode body) {
        return toEntity(service.transfer(key, body));
    }

    @PostMapping("/deposits")
    ResponseEntity<JsonNode> deposit(@RequestHeader(name = "Idempotency-Key", required = false) String key,
                                     @RequestBody JsonNode body) {
        return toEntity(service.deposit(key, body));
    }

    @GetMapping("/transfers/{id}")
    ResponseEntity<JsonNode> get(@PathVariable UUID id) {
        return transfers.find(id)
                .<ResponseEntity<JsonNode>>map(t -> ResponseEntity.ok(view(t)))
                .orElseGet(() -> toEntity(service.error(404, "TRANSFER_NOT_FOUND", "Transfer not found")));
    }

    /** History of one account (payer or payee side), newest first; {@code before} is the last transferId seen. */
    @GetMapping("/transfers")
    ResponseEntity<JsonNode> history(@RequestParam UUID accountId,
                                     @RequestParam(defaultValue = "20") int limit,
                                     @RequestParam(required = false) UUID before) {
        if (limit < 1 || limit > 50) return toEntity(service.error(400, "INVALID_REQUEST", "limit must be between 1 and 50"));
        ArrayNode list = mapper.createArrayNode();
        transfers.history(accountId, limit, before).forEach(t -> list.add(view(t)));
        return ResponseEntity.ok(list);
    }

    private ObjectNode view(TransferRepository.Transfer t) {
        return mapper.createObjectNode()
                .put("transferId", t.id().toString())
                .put("kind", t.kind())
                .put("status", t.status().name())
                .put("terminal", t.terminal())
                .put("amountCents", t.amountCents())
                .put("payerAccountId", t.payerAccountId().toString())
                .put("payeeAccountId", t.payeeAccountId().toString())
                .put("chargeId", t.chargeId() == null ? null : t.chargeId().toString())
                .put("failureReason", t.failureReason())
                .put("createdAt", t.createdAt().toString());
    }

    private static ResponseEntity<JsonNode> toEntity(StoredResponse r) {
        return ResponseEntity.status(r.status()).body(r.body());
    }
}
