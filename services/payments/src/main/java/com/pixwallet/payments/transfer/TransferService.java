package com.pixwallet.payments.transfer;

import com.pixwallet.messaging.EventEnvelope;
import com.pixwallet.messaging.outbox.OutboxWriter;
import com.pixwallet.payments.idempotency.IdempotencyResult;
import com.pixwallet.payments.idempotency.IdempotencyService;
import com.pixwallet.payments.idempotency.StoredResponse;
import com.pixwallet.payments.limit.NightLimitRepository;
import com.pixwallet.payments.limit.NightWindow;
import com.pixwallet.payments.saga.KafkaConfig;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.Map;
import java.util.UUID;
import java.util.function.BiFunction;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Starts transfer, deposit and charge-payment sagas. Idempotency begin/abandon run outside the business transaction;
 * the transfer row, its first command (fraud check or ledger post) and the stored response commit in one transaction.
 */
@Service
public class TransferService {

    public static final UUID CASH_IN = UUID.fromString("00000000-0000-0000-0000-000000000001");
    static final long MAX_AMOUNT_CENTS = 10_000_000_000L;
    private static final Pattern IDEMPOTENCY_KEY = Pattern.compile("[A-Za-z0-9_-]{1,64}");
    private static final Logger log = LoggerFactory.getLogger(TransferService.class);

    private final IdempotencyService idempotency;
    private final AccountsClient accounts;
    private final TransferRepository transfers;
    private final OutboxWriter outbox;
    private final TransactionTemplate tx;
    private final JsonMapper mapper;
    private final Duration retryAfter;
    private final NightLimitRepository nightLimit;
    private final Clock clock;
    private final long nightLimitCents;
    private final ZoneId nightLimitZone;

    public TransferService(IdempotencyService idempotency, AccountsClient accounts, TransferRepository transfers,
                           OutboxWriter outbox, TransactionTemplate tx, JsonMapper mapper,
                           @Value("${saga.retry-after:5s}") Duration retryAfter, NightLimitRepository nightLimit,
                           Clock clock, @Value("${night-limit.cents}") long nightLimitCents,
                           @Value("${night-limit.zone}") ZoneId nightLimitZone) {
        this.idempotency = idempotency;
        this.accounts = accounts;
        this.transfers = transfers;
        this.outbox = outbox;
        this.tx = tx;
        this.mapper = mapper;
        this.retryAfter = retryAfter;
        this.nightLimit = nightLimit;
        this.clock = clock;
        this.nightLimitCents = nightLimitCents;
        this.nightLimitZone = nightLimitZone;
    }

    public StoredResponse transfer(String key, JsonNode body) {
        StoredResponse invalid = validate(key, body);
        if (invalid != null) return invalid;
        UUID payer = uuid(body, "payerAccountId");
        String pixKey = body.path("pixKey").isString() ? body.path("pixKey").asString() : "";
        if (payer == null || pixKey.isBlank()) return error(400, "INVALID_REQUEST", "payerAccountId and pixKey are required");
        if (payer.equals(CASH_IN)) return error(400, "INVALID_REQUEST", "The system account cannot pay");
        long amount = body.path("amountCents").asLong();

        return idempotent(key, IdempotencyService.requestHash("POST", "/transfers", body), () -> {
            var payerAccount = accounts.findAccount(payer);
            if (payerAccount.isEmpty()) return store(key, error(404, "ACCOUNT_NOT_FOUND", "Payer account not found"));
            boolean limited = "PERSON".equals(payerAccount.get().type());
            switch (accounts.resolve(pixKey)) {
                case AccountsClient.Resolution.Rejected r -> {
                    log.info("PIX key {} not resolved: {}", mask(pixKey), r.body().path("code").asString());
                    return store(key, new StoredResponse(r.status(), r.body()));
                }
                case AccountsClient.Resolution.Found f when f.accountId().equals(payer) ->
                        { return store(key, error(422, "SAME_ACCOUNT", "Payer and payee are the same account")); }
                case AccountsClient.Resolution.Found f ->
                        { return start(key, "TRANSFER", payer, f.accountId(), amount, null, limited, NO_GUARD); }
            }
        });
    }

    public StoredResponse deposit(String key, JsonNode body) {
        StoredResponse invalid = validate(key, body);
        if (invalid != null) return invalid;
        UUID account = uuid(body, "accountId");
        if (account == null) return error(400, "INVALID_REQUEST", "accountId is required");
        long amount = body.path("amountCents").asLong();

        return idempotent(key, IdempotencyService.requestHash("POST", "/deposits", body), () -> {
            if (account.equals(CASH_IN)) return store(key, error(422, "SAME_ACCOUNT", "Cannot deposit into the system account"));
            if (accounts.findAccount(account).isEmpty()) {
                return store(key, error(404, "ACCOUNT_NOT_FOUND", "Account not found"));
            }
            return start(key, "DEPOSIT", CASH_IN, account, amount, null, false, NO_GUARD);
        });
    }

    public static EventEnvelope postRequested(UUID sagaId, UUID debit, UUID credit, long amountCents) {
        return EventEnvelope.of("LedgerPostRequested", sagaId.toString(), Map.of(
                "sagaId", sagaId, "debitAccountId", debit, "creditAccountId", credit, "amountCents", amountCents));
    }

    public static EventEnvelope fraudCheckRequested(UUID sagaId, String kind, UUID payer, UUID payee,
                                                    long amountCents, Instant requestedAt) {
        return EventEnvelope.of("FraudCheckRequested", sagaId.toString(), Map.of(
                "sagaId", sagaId, "kind", kind, "payerAccountId", payer, "payeeAccountId", payee,
                "amountCents", amountCents, "requestedAt", requestedAt.toString()));
    }

    public static EventEnvelope cancelRequested(UUID sagaId) {
        return EventEnvelope.of("LedgerCancelRequested", sagaId.toString(), Map.of("sagaId", sagaId));
    }

    /** Header and amount checks run before begin(), so a rejected request stores nothing and can be corrected. */
    public StoredResponse validate(String key, JsonNode body) {
        StoredResponse invalid = validateRequest(key, body);
        if (invalid != null) return invalid;
        JsonNode amount = body.path("amountCents");
        // integral only: a fractional amount must never be truncated into a different value
        if (!amount.isIntegralNumber() || !amount.canConvertToLong()
                || amount.asLong() < 1 || amount.asLong() > MAX_AMOUNT_CENTS) {
            return error(400, "INVALID_AMOUNT", "amountCents must be an integer between 1 and " + MAX_AMOUNT_CENTS);
        }
        return null;
    }

    /** Idempotency-Key header format and a JSON object body; runs before begin(). */
    public StoredResponse validateRequest(String key, JsonNode body) {
        if (key == null || !IDEMPOTENCY_KEY.matcher(key).matches()) {
            return error(400, "INVALID_IDEMPOTENCY_KEY", "Idempotency-Key header must be 1-64 chars of [A-Za-z0-9_-]");
        }
        if (body == null || !body.isObject()) return error(400, "INVALID_REQUEST", "JSON object body required");
        return null;
    }

    public StoredResponse idempotent(String key, String hash, Supplier<StoredResponse> work) {
        switch (idempotency.begin(key, hash)) {
            case IdempotencyResult.Replay r -> { return r.response(); }
            case IdempotencyResult.InProgress i -> {
                return error(409, "IN_PROGRESS", "A request with this Idempotency-Key is still being processed");
            }
            case IdempotencyResult.HashMismatch m -> {
                return error(422, "IDEMPOTENCY_KEY_REUSED", "Idempotency-Key was used with a different request");
            }
            case IdempotencyResult.Proceed p -> { }
        }
        try {
            return work.get();
        } catch (AccountsClient.AccountsUnavailableException e) {
            // nothing was decided: release the key so the client's retry is evaluated again
            idempotency.abandon(key);
            log.warn("Accounts unavailable, request not processed: {}", e.getMessage());
            return error(503, "ACCOUNTS_UNAVAILABLE", "Accounts service unavailable, retry with the same Idempotency-Key");
        }
    }

    public StoredResponse store(String key, StoredResponse response) {
        tx.executeWithoutResult(s -> idempotency.complete(key, response));
        return response;
    }

    /** A first saga step run in the start transaction: null to go on, or the refusal to store. */
    public static final BiFunction<UUID, Instant, StoredResponse> NO_GUARD = (transferId, now) -> null;

    /**
     * Starts a saga. {@code guard} runs first in the transaction with the new transfer id and the clock's now
     * (charge payments claim the charge there). With {@code nightLimited} (a PERSON payer on a limited kind) and
     * now inside a night window, the reservation commits with the saga row, its command and the stored response.
     * A refusal (guard or 422 NIGHT_LIMIT_EXCEEDED) rolls back every change of that transaction and is then
     * stored on its own, so no saga row is written.
     */
    public StoredResponse start(String key, String kind, UUID payer, UUID payee, long amount, UUID chargeId,
                                boolean nightLimited, BiFunction<UUID, Instant, StoredResponse> guard) {
        UUID id = UUID.randomUUID();
        Instant now = clock.instant();
        LocalDate window = nightLimited ? NightWindow.of(now, nightLimitZone).orElse(null) : null;
        // deposits and refunds move money the platform already vouches for; transfers and charge payments are scored first
        boolean fraudChecked = "TRANSFER".equals(kind) || "CHARGE_PAYMENT".equals(kind);
        TransferStatus initial = fraudChecked ? TransferStatus.FRAUD_PENDING : TransferStatus.POST_REQUESTED;
        var acceptedBody = mapper.createObjectNode()
                .put("transferId", id.toString()).put("status", initial.name());
        if (chargeId != null) acceptedBody.put("chargeId", chargeId.toString());
        StoredResponse accepted = new StoredResponse(202, acceptedBody);
        MDC.put("saga_id", id.toString());
        MDC.put("transfer_id", id.toString());
        try {
            StoredResponse result = tx.execute(s -> {
                StoredResponse refused = guard.apply(id, now);
                if (refused == null && window != null && !nightLimit.reserve(payer, window, amount, nightLimitCents)) {
                    refused = error(422, "NIGHT_LIMIT_EXCEEDED", "Night limit exceeded for this account (20:00-06:00)");
                }
                if (refused != null) {
                    s.setRollbackOnly();
                    return refused;
                }
                transfers.insert(id, kind, payer, payee, amount, chargeId, window, now, initial, retryAfter);
                // key = debit account: all commands touching one payer stay ordered on one partition
                if (fraudChecked) {
                    outbox.enqueue(KafkaConfig.FRAUD_COMMANDS, payer.toString(),
                            fraudCheckRequested(id, kind, payer, payee, amount, now));
                } else {
                    outbox.enqueue(KafkaConfig.LEDGER_COMMANDS, payer.toString(), postRequested(id, payer, payee, amount));
                }
                idempotency.complete(key, accepted);
                return accepted;
            });
            if (result == accepted) {
                log.info("{} saga started amountCents={} nightWindow={}", kind, amount, window);
                return result;
            }
            log.info("{} refused: {} amountCents={} nightWindow={}", kind, result.body().path("code").asString(),
                    amount, window);
            return store(key, result);
        } finally {
            MDC.remove("saga_id");
            MDC.remove("transfer_id");
        }
    }

    public static UUID uuid(JsonNode body, String field) {
        JsonNode n = body.path(field);
        if (!n.isString()) return null;
        try {
            return UUID.fromString(n.asString());
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    public StoredResponse error(int status, String code, String message) {
        return new StoredResponse(status, mapper.createObjectNode().put("code", code).put("message", message));
    }

    /** For logs only: hides everything but the last 2 characters. */
    static String mask(String s) {
        if (s == null || s.length() <= 2) return "**";
        return "*".repeat(s.length() - 2) + s.substring(s.length() - 2);
    }
}
