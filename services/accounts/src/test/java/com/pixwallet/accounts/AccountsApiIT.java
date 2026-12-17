package com.pixwallet.accounts;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.web.server.LocalServerPort;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

class AccountsApiIT extends AbstractAccountsIT {

    record Res(int status, JsonNode body) {}

    @LocalServerPort int port;
    @Autowired JsonMapper mapper;
    static final AtomicInteger SEQ = new AtomicInteger(100_000_000);

    /** Unique valid CPF from a 9-digit base. */
    static String cpf() {
        String base = String.valueOf(SEQ.incrementAndGet());
        int d1 = digit(base, 10), d2 = digit(base + d1, 11);
        return base + d1 + d2;
    }

    static int digit(String s, int weight) {
        int sum = 0;
        for (char c : s.toCharArray()) sum += (c - '0') * weight--;
        int r = sum * 10 % 11;
        return r == 10 ? 0 : r;
    }

    Res call(String method, String path, String json) throws Exception {
        var b = HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                .header("Content-Type", "application/json");
        b.method(method, json == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(json));
        var r = HttpClient.newHttpClient().send(b.build(), HttpResponse.BodyHandlers.ofString());
        return new Res(r.statusCode(), mapper.readTree(r.body()));
    }

    String newAccount(String name, String cpf) throws Exception {
        Res r = call("POST", "/accounts", "{\"holderName\":\"" + name + "\",\"cpf\":\"" + cpf + "\"}");
        assertThat(r.status()).isEqualTo(201);
        return r.body().get("accountId").asString();
    }

    Res key(String account, String type, String value) throws Exception {
        String v = value == null ? "" : ",\"value\":\"" + value + "\"";
        return call("POST", "/accounts/" + account + "/pix-keys", "{\"type\":\"" + type + "\"" + v + "}");
    }

    @Test
    void getAccountReturnsItOr404() throws Exception {
        String id = newAccount("Ines Prado", cpf());
        Res ok = call("GET", "/accounts/" + id, null);
        assertThat(ok.status()).isEqualTo(200);
        assertThat(ok.body().get("accountId").asString()).isEqualTo(id);

        Res missing = call("GET", "/accounts/" + java.util.UUID.randomUUID(), null);
        assertThat(missing.status()).isEqualTo(404);
        assertThat(missing.body().get("code").asString()).isEqualTo("ACCOUNT_NOT_FOUND");
    }

    @Test
    void createAccountValidation() throws Exception {
        String cpf = cpf();
        Res r = call("POST", "/accounts", "{\"holderName\":\"Ana Maria Souza\",\"cpf\":\"" + cpf + "\"}");
        assertThat(r.status()).isEqualTo(201);
        assertThat(r.body().get("type").asString()).isEqualTo("PERSON");
        assertThat(r.body().get("holderName").asString()).isEqualTo("Ana Maria Souza");

        Res dup = call("POST", "/accounts", "{\"holderName\":\"Other\",\"cpf\":\"" + cpf + "\"}");
        assertThat(dup.status()).isEqualTo(409);
        assertThat(dup.body().get("code").asString()).isEqualTo("ACCOUNT_EXISTS");

        Res bad = call("POST", "/accounts", "{\"holderName\":\"X\",\"cpf\":\"12345678900\"}");
        assertThat(bad.status()).isEqualTo(400);
        assertThat(bad.body().get("code").asString()).isEqualTo("INVALID_CPF");
    }

    @Test
    void emailKeyIsNormalizedUniqueAndResolvable() throws Exception {
        String a = newAccount("Ana Maria Souza", cpf());
        String b = newAccount("Bruno Lima", cpf());

        Res k = key(a, "EMAIL", "Ana@Mail.com ");
        assertThat(k.status()).isEqualTo(201);
        assertThat(k.body().get("keyValue").asString()).isEqualTo("ana@mail.com");

        Res taken = key(b, "EMAIL", "ana@mail.com");
        assertThat(taken.status()).isEqualTo(409);
        assertThat(taken.body().get("code").asString()).isEqualTo("PIX_KEY_TAKEN");

        Res found = call("GET", "/pix-keys/ANA@mail.com", null);
        assertThat(found.status()).isEqualTo(200);
        assertThat(found.body().get("accountId").asString()).isEqualTo(a);
        assertThat(found.body().get("holderNameMasked").asString()).isEqualTo("Ana M. S.");

        Res missing = call("GET", "/pix-keys/nobody@mail.com", null);
        assertThat(missing.status()).isEqualTo(404);
        assertThat(missing.body().get("code").asString()).isEqualTo("PIX_KEY_NOT_FOUND");
    }

    @Test
    void phoneFormatsResolveToSameKey() throws Exception {
        String a = newAccount("Carla Dias", cpf());
        String b = newAccount("Davi Rocha", cpf());
        assertThat(key(a, "PHONE", "+55 (21) 97777-6666").status()).isEqualTo(201);
        assertThat(key(b, "PHONE", "21977776666").status()).isEqualTo(409);
        Res found = call("GET", "/pix-keys/5521977776666", null);
        assertThat(found.status()).isEqualTo(200);
        assertThat(found.body().get("accountId").asString()).isEqualTo(a);
    }

    @Test
    void cpfKeyMustMatchAccountAndRandomIsGenerated() throws Exception {
        String cpf = cpf();
        String a = newAccount("Eva Nunes", cpf);
        Res mismatch = key(a, "CPF", cpf());
        assertThat(mismatch.status()).isEqualTo(422);
        assertThat(mismatch.body().get("code").asString()).isEqualTo("CPF_MISMATCH");
        assertThat(key(a, "CPF", cpf).status()).isEqualTo(201);

        Res rnd = key(a, "RANDOM", null);
        assertThat(rnd.status()).isEqualTo(201);
        assertThat(java.util.UUID.fromString(rnd.body().get("keyValue").asString())).isNotNull();
    }

    @Test
    void sixthKeyRejected() throws Exception {
        String a = newAccount("Fabio Reis", cpf());
        for (int i = 0; i < 5; i++) assertThat(key(a, "RANDOM", null).status()).isEqualTo(201);
        Res sixth = key(a, "RANDOM", null);
        assertThat(sixth.status()).isEqualTo(422);
        assertThat(sixth.body().get("code").asString()).isEqualTo("KEY_LIMIT");
    }

    @Test
    void ambiguousRawValueIs422() throws Exception {
        // 11 digits that is simultaneously a valid CPF key and (as national number) a phone key.
        String cpf = cpf();
        String a = newAccount("Gil Souza", cpf);
        String b = newAccount("Hana Lopes", cpf());
        assertThat(key(a, "CPF", cpf).status()).isEqualTo(201);
        assertThat(key(b, "PHONE", cpf).status()).isEqualTo(201);
        Res r = call("GET", "/pix-keys/" + cpf, null);
        assertThat(r.status()).isEqualTo(422);
        assertThat(r.body().get("code").asString()).isEqualTo("AMBIGUOUS_KEY");
    }
}
