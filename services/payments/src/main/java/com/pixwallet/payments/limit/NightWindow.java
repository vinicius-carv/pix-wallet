package com.pixwallet.payments.limit;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.Optional;

/** The 20:00-06:00 local night window; its key is the local date of the 20:00 that opens it. */
public final class NightWindow {

    private static final LocalTime OPENS = LocalTime.of(20, 0);
    private static final LocalTime CLOSES = LocalTime.of(6, 0);

    private NightWindow() {}

    public static Optional<LocalDate> of(Instant at, ZoneId zone) {
        ZonedDateTime local = at.atZone(zone);
        LocalTime t = local.toLocalTime();
        if (!t.isBefore(OPENS)) return Optional.of(local.toLocalDate());
        if (t.isBefore(CLOSES)) return Optional.of(local.toLocalDate().minusDays(1));
        return Optional.empty();
    }
}
