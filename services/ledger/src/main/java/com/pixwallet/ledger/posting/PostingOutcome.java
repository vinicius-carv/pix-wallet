package com.pixwallet.ledger.posting;

import java.util.UUID;

public sealed interface PostingOutcome {
    UUID sagaId();

    record Posted(UUID sagaId, UUID postingId) implements PostingOutcome {}

    record Rejected(UUID sagaId, String reason) implements PostingOutcome {}

    record Cancelled(UUID sagaId) implements PostingOutcome {}
}
