package com.pixwallet.accounts;

import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** Singleton container, one shared Spring context for all ITs. */
@SpringBootTest(classes = AccountsApplication.class, properties = "spring.config.name=accounts,application", webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
public abstract class AbstractAccountsIT {

    protected static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:17");

    static {
        POSTGRES.start();
    }

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry r) {
        r.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        r.add("spring.datasource.username", POSTGRES::getUsername);
        r.add("spring.datasource.password", POSTGRES::getPassword);
    }
}
