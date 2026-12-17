package com.pixwallet.payments.transfer;

import com.pixwallet.payments.idempotency.StoredResponse;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.databind.JsonNode;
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
                .<ResponseEntity<JsonNode>>map(t -> ResponseEntity.ok(mapper.createObjectNode()
                        .put("transferId", t.id().toString())
                        .put("kind", t.kind())
                        .put("status", t.status().name())
                        .put("amountCents", t.amountCents())
                        .put("failureReason", t.failureReason())))
                .orElseGet(() -> toEntity(service.error(404, "TRANSFER_NOT_FOUND", "Transfer not found")));
    }

    @ExceptionHandler(HttpMessageNotReadableException.class)
    ResponseEntity<JsonNode> unreadable() {
        return toEntity(service.error(400, "INVALID_REQUEST", "Malformed request body"));
    }

    private static ResponseEntity<JsonNode> toEntity(StoredResponse r) {
        return ResponseEntity.status(r.status()).body(r.body());
    }
}
