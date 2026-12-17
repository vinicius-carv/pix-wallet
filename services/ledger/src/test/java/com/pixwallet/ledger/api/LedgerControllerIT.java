package com.pixwallet.ledger.api;

import static org.assertj.core.api.Assertions.assertThat;

import com.pixwallet.ledger.AbstractLedgerIT;
import com.pixwallet.ledger.posting.PostingService;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import tools.jackson.databind.json.JsonMapper;

@SpringBootTest(classes = com.pixwallet.ledger.LedgerApplication.class, properties = "spring.config.name=ledger,application", webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class LedgerControllerIT extends AbstractLedgerIT {

    @LocalServerPort int port;
    @Autowired PostingService postings;
    @Autowired JsonMapper mapper;

    private String get(String path) throws Exception {
        return HttpClient.newHttpClient()
                .send(HttpRequest.newBuilder(URI.create("http://localhost:" + port + path)).build(),
                        HttpResponse.BodyHandlers.ofString())
                .body();
    }

    @Test
    void balanceAndEntries() throws Exception {
        UUID acct = UUID.randomUUID();
        postings.post(UUID.randomUUID(), PostingService.CASH_IN, acct, 500);

        var balance = mapper.readTree(get("/accounts/" + acct + "/balance"));
        assertThat(balance.get("balanceCents").asLong()).isEqualTo(500);
        assertThat(balance.get("accountId").asString()).isEqualTo(acct.toString());

        var entries = mapper.readTree(get("/accounts/" + acct + "/entries?limit=50"));
        assertThat(entries).hasSize(1);
        assertThat(entries.get(0).get("amountCents").asLong()).isEqualTo(500);
    }
}
