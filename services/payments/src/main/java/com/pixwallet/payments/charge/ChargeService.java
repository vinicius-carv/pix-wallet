package com.pixwallet.payments.charge;

import com.pixwallet.payments.charge.ChargeRepository.Charge;
import com.pixwallet.payments.idempotency.IdempotencyService;
import com.pixwallet.payments.idempotency.StoredResponse;
import com.pixwallet.payments.transfer.AccountsClient;
import com.pixwallet.payments.transfer.TransferService;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/** QR charges: creation and payment by BR Code. Payment reuses the transfer saga start path. */
@Service
public class ChargeService {

    static final String CITY = "São Paulo";
    static final int MAX_DESCRIPTION = 72;
    static final int MAX_LIST = 100;
    private static final Logger log = LoggerFactory.getLogger(ChargeService.class);

    private final TransferService saga;
    private final ChargeRepository charges;
    private final AccountsClient accounts;
    private final TransactionTemplate tx;
    private final JsonMapper mapper;
    private final IdempotencyService idempotency;
    private final Clock clock;

    public ChargeService(TransferService saga, ChargeRepository charges, AccountsClient accounts, TransactionTemplate tx,
                         JsonMapper mapper, IdempotencyService idempotency, Clock clock) {
        this.saga = saga;
        this.charges = charges;
        this.accounts = accounts;
        this.tx = tx;
        this.mapper = mapper;
        this.idempotency = idempotency;
        this.clock = clock;
    }

    public StoredResponse create(String key, JsonNode body) {
        StoredResponse invalid = saga.validate(key, body);
        if (invalid != null) return invalid;
        UUID merchant = TransferService.uuid(body, "merchantAccountId");
        if (merchant == null) return saga.error(400, "INVALID_REQUEST", "merchantAccountId is required");
        JsonNode exp = body.path("expiresInMinutes");
        int minutes = 60;
        if (!exp.isMissingNode() && !exp.isNull()) {
            if (!exp.isIntegralNumber() || !exp.canConvertToInt() || exp.asInt() < 1 || exp.asInt() > 1440) {
                return saga.error(400, "INVALID_EXPIRY", "expiresInMinutes must be an integer between 1 and 1440");
            }
            minutes = exp.asInt();
        }
        JsonNode desc = body.path("description");
        String description = null;
        if (!desc.isMissingNode() && !desc.isNull()) {
            if (!desc.isString() || !validDescription(desc.asString())) {
                return saga.error(400, "INVALID_DESCRIPTION",
                        "description must be text of at most " + MAX_DESCRIPTION + " characters, without control characters");
            }
            description = desc.asString();
        }
        long amount = body.path("amountCents").asLong();
        int expiresIn = minutes;
        String text = description;

        return saga.idempotent(key, IdempotencyService.requestHash("POST", "/charges", body), () -> {
            var account = accounts.findAccount(merchant);
            if (account.isEmpty()) return saga.store(key, saga.error(404, "ACCOUNT_NOT_FOUND", "Merchant account not found"));
            if (!"MERCHANT".equals(account.get().type())) {
                return saga.store(key, saga.error(422, "NOT_A_MERCHANT", "Only merchant accounts can create charges"));
            }
            UUID id = UUID.randomUUID();
            // DB keeps microseconds: the stored 201 must equal what GET returns later
            Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS);
            Instant expiresAt = now.plus(Duration.ofMinutes(expiresIn));
            String brCode = BrCode.encode(id, amount, Objects.toString(account.get().holderName(), ""), CITY);
            StoredResponse created = new StoredResponse(201, view(new Charge(id, merchant, amount, text,
                    ChargeStatus.PENDING, expiresAt, brCode, null, null, 0, now)));
            tx.executeWithoutResult(s -> {
                charges.insert(id, merchant, amount, text, brCode, now, expiresAt);
                idempotency.complete(key, created);
            });
            log.info("charge created chargeId={} amountCents={} expiresAt={}", id, amount, expiresAt);
            return created;
        });
    }

    public StoredResponse pay(String key, JsonNode body) {
        StoredResponse invalid = saga.validateRequest(key, body);
        if (invalid != null) return invalid;
        UUID payer = TransferService.uuid(body, "payerAccountId");
        if (payer == null) return saga.error(400, "INVALID_REQUEST", "payerAccountId is required");
        if (payer.equals(TransferService.CASH_IN)) return saga.error(400, "INVALID_REQUEST", "The system account cannot pay");
        BrCode.Parsed parsed;
        try {
            parsed = BrCode.parse(body.path("brCode").isString() ? body.path("brCode").asString() : null);
        } catch (BrCode.InvalidBrCodeException e) {
            log.info("BR Code rejected: {}", e.getMessage());
            return invalidBrCode();
        }
        // the amount is immutable, so this read before begin() is safe; a mismatch stores nothing for the key
        Optional<Charge> known = charges.find(parsed.chargeId());
        if (known.isPresent() && known.get().amountCents() != parsed.amountCents()) {
            log.info("BR Code rejected: amount differs from charge chargeId={}", parsed.chargeId());
            return invalidBrCode();
        }

        return saga.idempotent(key, IdempotencyService.requestHash("POST", "/charge-payments", body), () -> {
            if (known.isEmpty()) return saga.store(key, saga.error(404, "CHARGE_NOT_FOUND", "Charge not found"));
            Charge charge = known.get();
            var payerAccount = accounts.findAccount(payer);
            if (payerAccount.isEmpty()) return saga.store(key, saga.error(404, "ACCOUNT_NOT_FOUND", "Payer account not found"));
            if (payer.equals(charge.merchantAccountId())) {
                return saga.store(key, saga.error(422, "SAME_ACCOUNT", "Payer and payee are the same account"));
            }
            boolean limited = "PERSON".equals(payerAccount.get().type());
            return saga.start(key, "CHARGE_PAYMENT", payer, charge.merchantAccountId(), charge.amountCents(),
                    charge.id(), limited, (transferId, now) -> charges.markPaying(charge.id(), payer, transferId, now)
                            ? null
                            : saga.error(409, "CHARGE_NOT_PAYABLE", "Charge is not pending or has expired"));
        });
    }

    public Optional<ObjectNode> get(UUID id) {
        return charges.find(id).map(this::view);
    }

    public List<ObjectNode> list(UUID merchant) {
        return charges.byMerchant(merchant, MAX_LIST).stream().map(this::view).toList();
    }

    public Optional<String> brCode(UUID id) {
        return charges.find(id).map(Charge::brCode);
    }

    ObjectNode view(Charge c) {
        return mapper.createObjectNode()
                .put("chargeId", c.id().toString())
                .put("merchantAccountId", c.merchantAccountId().toString())
                .put("amountCents", c.amountCents())
                .put("description", c.description())
                .put("status", c.status().name())
                .put("expiresAt", c.expiresAt().toString())
                .put("refundedCents", c.refundedCents())
                .put("refundableCents", c.refundableCents())
                .put("brCode", c.brCode())
                .put("paidByAccountId", c.paidByAccountId() == null ? null : c.paidByAccountId().toString());
    }

    private StoredResponse invalidBrCode() {
        return saga.error(400, "INVALID_BR_CODE", "brCode is not a valid code for a charge");
    }

    static boolean validDescription(String s) {
        return s.codePointCount(0, s.length()) <= MAX_DESCRIPTION && s.codePoints().noneMatch(Character::isISOControl);
    }
}
