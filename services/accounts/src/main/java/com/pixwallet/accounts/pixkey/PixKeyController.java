package com.pixwallet.accounts.pixkey;

import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
class PixKeyController {

    record RegisterKey(KeyType type, String value) {}

    private final PixKeyService keys;

    PixKeyController(PixKeyService keys) {
        this.keys = keys;
    }

    @PostMapping("/accounts/{id}/pix-keys")
    @ResponseStatus(HttpStatus.CREATED)
    PixKeyService.Registered register(@PathVariable UUID id, @RequestBody RegisterKey req) {
        return keys.register(id, req.type(), req.value());
    }

    @GetMapping("/pix-keys/{value}")
    PixKeyService.Resolved resolve(@PathVariable String value) {
        return keys.resolve(value);
    }
}
