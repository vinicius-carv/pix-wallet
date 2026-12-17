package com.pixwallet.payments.charge;

import com.pixwallet.payments.idempotency.StoredResponse;
import java.util.UUID;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

@RestController
class ChargeController {

    static final int QR_SIZE = 300;

    private final ChargeService service;
    private final RefundService refunds;
    private final JsonMapper mapper;

    ChargeController(ChargeService service, RefundService refunds, JsonMapper mapper) {
        this.service = service;
        this.refunds = refunds;
        this.mapper = mapper;
    }

    @PostMapping("/charges")
    ResponseEntity<JsonNode> create(@RequestHeader(name = "Idempotency-Key", required = false) String key,
                                    @RequestBody JsonNode body) {
        return toEntity(service.create(key, body));
    }

    @PostMapping("/charge-payments")
    ResponseEntity<JsonNode> pay(@RequestHeader(name = "Idempotency-Key", required = false) String key,
                                 @RequestBody JsonNode body) {
        return toEntity(service.pay(key, body));
    }

    /** A non-UUID id is answered 400 INVALID_REQUEST by ApiExceptionHandler. */
    @PostMapping("/charges/{id}/refunds")
    ResponseEntity<JsonNode> refund(@RequestHeader(name = "Idempotency-Key", required = false) String key,
                                    @PathVariable UUID id, @RequestBody JsonNode body) {
        return toEntity(refunds.refund(key, id, body));
    }

    @GetMapping("/charges/{id}")
    ResponseEntity<JsonNode> get(@PathVariable UUID id) {
        return service.get(id).<ResponseEntity<JsonNode>>map(ResponseEntity::ok).orElseGet(this::notFound);
    }

    /** Newest first, at most 100. */
    @GetMapping("/charges")
    ResponseEntity<JsonNode> list(@RequestParam UUID merchantAccountId) {
        var array = mapper.createArrayNode();
        service.list(merchantAccountId).forEach(array::add);
        return ResponseEntity.ok(array);
    }

    @GetMapping("/charges/{id}/qr.png")
    ResponseEntity<?> qr(@PathVariable UUID id) {
        return service.brCode(id)
                .<ResponseEntity<?>>map(code -> ResponseEntity.ok().contentType(MediaType.IMAGE_PNG)
                        .body(QrImage.png(code, QR_SIZE)))
                .orElseGet(() -> ResponseEntity.status(404).contentType(MediaType.APPLICATION_JSON)
                        .body(notFound().getBody()));
    }

    private ResponseEntity<JsonNode> notFound() {
        return ResponseEntity.status(404).body(mapper.createObjectNode()
                .put("code", "CHARGE_NOT_FOUND").put("message", "Charge not found"));
    }

    private static ResponseEntity<JsonNode> toEntity(StoredResponse r) {
        return ResponseEntity.status(r.status()).body(r.body());
    }
}
