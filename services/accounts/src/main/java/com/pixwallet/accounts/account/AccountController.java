package com.pixwallet.accounts.account;

import org.springframework.http.HttpStatus;
import java.util.UUID;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
class AccountController {

    record CreateAccount(String holderName, String cpf) {}

    private final AccountService accounts;

    AccountController(AccountService accounts) {
        this.accounts = accounts;
    }

    @PostMapping("/accounts")
    @ResponseStatus(HttpStatus.CREATED)
    AccountService.Account create(@RequestBody CreateAccount req) {
        return accounts.create(req.holderName(), req.cpf());
    }

    @GetMapping("/accounts/{id}")
    AccountService.Account get(@PathVariable UUID id) {
        return accounts.get(id);
    }
}
