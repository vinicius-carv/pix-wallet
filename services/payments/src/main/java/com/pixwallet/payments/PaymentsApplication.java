package com.pixwallet.payments;

import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.builder.SpringApplicationBuilder;

@SpringBootApplication
public class PaymentsApplication {

    public static void main(String[] args) {
        new SpringApplicationBuilder(PaymentsApplication.class)
                // payments.yml, not application.yml: the three services must share one classpath in the system tests
                .properties("spring.config.name=payments").run(args);
    }
}
