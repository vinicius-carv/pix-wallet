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

    static final AtomicInteger CNPJ_SEQ = new AtomicInteger(10_000_000);

    /** Unique valid CNPJ: 8-digit root + 0001 branch + check digits. */
    static String cnpj() {
        String base = CNPJ_SEQ.incrementAndGet() + "0001";
        int[] w1 = {5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2};
        int[] w2 = {6, 5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2};
        int d1 = cnpjDigit(base, w1), d2 = cnpjDigit(base + d1, w2);
        return base + d1 + d2;
    }

    static int cnpjDigit(String s, int[] w) {
        int sum = 0;
        for (int i = 0; i < w.length; i++) sum += (s.charAt(i) - '0') * w[i];
        int r = sum % 11;
        return r < 2 ? 0 : 11 - r;
    }

    String newMerchant(String name) throws Exception {
        Res r = call("POST", "/accounts", "{\"holderName\":\"" + name + "\",\"type\":\"MERCHANT\",\"cnpj\":\"" + cnpj() + "\"}");
        assertThat(r.status()).isEqualTo(201);
        return r.body().get("accountId").asString();
    }

    @Test
    void createMerchant() throws Exception {
        String body = "{\"holderName\":\"Padaria Pão Bom\",\"type\":\"MERCHANT\",\"cnpj\":\"11.222.333/0001-81\"}";
        Res r = call("POST", "/accounts", body);
        assertThat(r.status()).isEqualTo(201);
        assertThat(r.body().get("type").asString()).isEqualTo("MERCHANT");
        String id = r.body().get("accountId").asString();
        assertThat(call("GET", "/accounts/" + id, null).body().get("type").asString()).isEqualTo("MERCHANT");

        Res dup = call("POST", "/accounts", body);
        assertThat(dup.status()).isEqualTo(409);
        assertThat(dup.body().get("code").asString()).isEqualTo("CNPJ_ALREADY_REGISTERED");

        Res bad = call("POST", "/accounts", "{\"holderName\":\"X\",\"type\":\"MERCHANT\",\"cnpj\":\"11222333000180\"}");
        assertThat(bad.status()).isEqualTo(400);
        assertThat(bad.body().get("code").asString()).isEqualTo("INVALID_CNPJ");

        Res cpfOnly = call("POST", "/accounts", "{\"holderName\":\"X\",\"type\":\"MERCHANT\",\"cpf\":\"" + cpf() + "\"}");
        assertThat(cpfOnly.status()).isEqualTo(400);
        assertThat(cpfOnly.body().get("code").asString()).isEqualTo("INVALID_CNPJ");

        Res type = call("POST", "/accounts", "{\"holderName\":\"X\",\"type\":\"BANK\",\"cpf\":\"" + cpf() + "\"}");
        assertThat(type.status()).isEqualTo(400);
        assertThat(type.body().get("code").asString()).isEqualTo("INVALID_REQUEST");

        Res blank = call("POST", "/accounts", "{\"holderName\":\"  \",\"cpf\":\"" + cpf() + "\"}");
        assertThat(blank.status()).isEqualTo(400);
        assertThat(blank.body().get("code").asString()).isEqualTo("INVALID_REQUEST");
    }

    @Test
    void listAccounts() throws Exception {
        newAccount("List A", cpf());
        newAccount("List B", cpf());
        String last = newAccount("List C", cpf());
        Res r = call("GET", "/accounts?limit=2", null);
        assertThat(r.status()).isEqualTo(200);
        assertThat(r.body().size()).isEqualTo(2);
        assertThat(r.body().get(0).get("accountId").asString()).isEqualTo(last);
        assertThat(r.body().get(0).get("type").asString()).isEqualTo("PERSON");
        assertThat(call("GET", "/accounts?limit=0", null).status()).isEqualTo(400);
        assertThat(call("GET", "/accounts?limit=101", null).status()).isEqualTo(400);
        assertThat(call("GET", "/accounts?limit=abc", null).body().get("code").asString()).isEqualTo("INVALID_REQUEST");
        assertThat(call("GET", "/accounts", null).status()).isEqualTo(200);
    }

    @Test
    void keysOfAccount() throws Exception {
        String a = newAccount("Keys Owner", cpf());
        assertThat(key(a, "EMAIL", "keys.owner@mail.com").status()).isEqualTo(201);
        String random = key(a, "RANDOM", null).body().get("keyValue").asString();
        Res r = call("GET", "/accounts/" + a + "/pix-keys", null);
        assertThat(r.status()).isEqualTo(200);
        assertThat(r.body().size()).isEqualTo(2);
        assertThat(r.body().get(0).get("type").asString()).isEqualTo("EMAIL");
        assertThat(r.body().get(0).get("value").asString()).isEqualTo("*".repeat(17) + "om");
        assertThat(r.body().get(1).get("value").asString())
                .isEqualTo("*".repeat(random.length() - 2) + random.substring(random.length() - 2));

        Res missing = call("GET", "/accounts/" + java.util.UUID.randomUUID() + "/pix-keys", null);
        assertThat(missing.status()).isEqualTo(404);
        assertThat(missing.body().get("code").asString()).isEqualTo("ACCOUNT_NOT_FOUND");
    }

    @Test
    void merchantCannotRegisterCpfKey() throws Exception {
        String m = newMerchant("Mercado Sol");
        Res cpfKey = key(m, "CPF", cpf());
        assertThat(cpfKey.status()).isEqualTo(422);
        assertThat(cpfKey.body().get("code").asString()).isEqualTo("CPF_KEY_NOT_ALLOWED");
        assertThat(key(m, "EMAIL", "loja@sol.com").status()).isEqualTo(201);
    }

    Res raw(String method, String path, String json, String contentType) throws Exception {
        var b = HttpRequest.newBuilder(URI.create("http://localhost:" + port + path));
        if (contentType != null) b.header("Content-Type", contentType);
        b.method(method, json == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(json));
        var r = HttpClient.newHttpClient().send(b.build(), HttpResponse.BodyHandlers.ofString());
        return new Res(r.statusCode(), mapper.readTree(r.body()));
    }

    void assertError(Res r, int status, String code) {
        assertThat(r.status()).isEqualTo(status);
        assertThat(r.body().get("code").asString()).isEqualTo(code);
    }

    @Test
    void malformedInputIsAlways4xxWithCode() throws Exception {
        assertError(raw("POST", "/accounts", null, "application/json"), 400, "INVALID_REQUEST");
        assertError(call("POST", "/accounts", "{\"holderName\":\"X\",\"cpf\":52998224725}"), 400, "INVALID_REQUEST");
        assertError(call("POST", "/accounts", "{\"holderName\":\"X\",\"type\":{},\"cpf\":\"" + cpf() + "\"}"), 400, "INVALID_REQUEST");
        assertThat(call("POST", "/accounts", "{\"holderName\":\"Null Type\",\"type\":null,\"cpf\":\"" + cpf() + "\"}")
                .body().get("type").asString()).isEqualTo("PERSON");
        assertError(call("GET", "/accounts?limit=", null), 400, "INVALID_REQUEST");
        assertError(call("POST", "/accounts", "{\"holderName\":\"A\\u0000B\",\"cpf\":\"" + cpf() + "\"}"), 400, "INVALID_REQUEST");
        String a = newAccount("Ctl Key", cpf());
        assertError(key(a, "EMAIL", "a\\u0000b@mail.com"), 400, "INVALID_KEY");
        assertError(call("GET", "/accounts/not-a-uuid", null), 400, "INVALID_REQUEST");
        assertError(call("DELETE", "/accounts", null), 405, "METHOD_NOT_ALLOWED");
        assertError(raw("POST", "/accounts", "x", "text/plain"), 415, "UNSUPPORTED_MEDIA_TYPE");
    }

    @Test
    void blankUnusedDocumentFieldIsIgnored() throws Exception {
        Res p = call("POST", "/accounts", "{\"holderName\":\"Blank Cnpj\",\"cpf\":\"" + cpf() + "\",\"cnpj\":\"\"}");
        assertThat(p.status()).isEqualTo(201);
        Res m = call("POST", "/accounts", "{\"holderName\":\"Blank Cpf\",\"type\":\"MERCHANT\",\"cpf\":\"\",\"cnpj\":\"" + cnpj() + "\"}");
        assertThat(m.status()).isEqualTo(201);
    }

    @Test
    void springHttpErrorsKeepTheirStatus() throws Exception {
        assertError(call("GET", "/nope", null), 404, "NOT_FOUND");
        var b = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/accounts")).header("Accept", "application/xml").GET();
        var r = HttpClient.newHttpClient().send(b.build(), HttpResponse.BodyHandlers.ofString());
        assertThat(r.statusCode()).isEqualTo(406);
    }
}
