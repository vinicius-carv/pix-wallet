package com.pixwallet.notifications.webhook;

import com.pixwallet.notifications.ApiException;
import com.pixwallet.notifications.webhook.DeliveryRepository.DeliveryView;
import com.pixwallet.notifications.webhook.WebhookEndpointService.EndpointView;
import com.pixwallet.notifications.webhook.WebhookEndpointService.PutResult;
import java.util.List;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.databind.JsonNode;

@RestController
class WebhookEndpointController {

    private final WebhookEndpointService service;
    private final DeliveryRepository deliveries;

    WebhookEndpointController(WebhookEndpointService service, DeliveryRepository deliveries) {
        this.service = service;
        this.deliveries = deliveries;
    }

    @PutMapping("/merchants/{id}/webhook")
    PutResult put(@PathVariable UUID id, @RequestBody JsonNode body) {
        if (!body.path("url").isString()) {
            throw new ApiException(HttpStatus.BAD_REQUEST, "INVALID_REQUEST", "url is required");
        }
        return service.put(id, body.path("url").asString());
    }

    @GetMapping("/merchants/{id}/webhook")
    EndpointView get(@PathVariable UUID id) {
        return service.view(id).orElseThrow(() ->
                new ApiException(HttpStatus.NOT_FOUND, "WEBHOOK_NOT_CONFIGURED", "No webhook configured"));
    }

    @DeleteMapping("/merchants/{id}/webhook")
    ResponseEntity<Void> delete(@PathVariable UUID id) {
        service.delete(id);
        return ResponseEntity.noContent().build();
    }

    @GetMapping("/merchants/{id}/webhook/deliveries")
    List<DeliveryView> deliveries(@PathVariable UUID id, @RequestParam(defaultValue = "50") int limit) {
        if (limit < 1 || limit > 100) {
            throw new ApiException(HttpStatus.BAD_REQUEST, "INVALID_REQUEST", "limit must be between 1 and 100");
        }
        return deliveries.list(id, limit);
    }
}
