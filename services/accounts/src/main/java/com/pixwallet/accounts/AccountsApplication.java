package com.pixwallet.accounts;

import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.builder.SpringApplicationBuilder;

@SpringBootApplication
public class AccountsApplication {

    public static void main(String[] args) {
        new SpringApplicationBuilder(AccountsApplication.class)
                // accounts.yml, not application.yml: the three services must share one classpath in the system tests
                .properties("spring.config.name=accounts").run(args);
    }
}
