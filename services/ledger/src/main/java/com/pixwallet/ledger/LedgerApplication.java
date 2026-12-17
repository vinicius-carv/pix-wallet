package com.pixwallet.ledger;

import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.builder.SpringApplicationBuilder;

@SpringBootApplication
public class LedgerApplication {

    public static void main(String[] args) {
        new SpringApplicationBuilder(LedgerApplication.class)
                // ledger.yml, not application.yml: the three services must share one classpath in the system tests
                .properties("spring.config.name=ledger").run(args);
    }
}
