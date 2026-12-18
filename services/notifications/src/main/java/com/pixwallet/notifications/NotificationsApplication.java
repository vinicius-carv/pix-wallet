package com.pixwallet.notifications;

import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.builder.SpringApplicationBuilder;

@SpringBootApplication
public class NotificationsApplication {

    public static void main(String[] args) {
        new SpringApplicationBuilder(NotificationsApplication.class)
                // notifications.yml, not application.yml: services share one classpath in the system tests
                .properties("spring.config.name=notifications").run(args);
    }
}
