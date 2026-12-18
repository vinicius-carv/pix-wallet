package com.pixwallet.payments.limit;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class NightWindowTest {

    static final ZoneId SP = ZoneId.of("America/Sao_Paulo");

    static Optional<LocalDate> at(String local) {
        return NightWindow.of(LocalDateTime.parse(local).atZone(SP).toInstant(), SP);
    }

    @Test
    void windowBoundaries() {
        LocalDate d17 = LocalDate.of(2026, 12, 17);
        assertThat(at("2026-12-17T19:59:59")).isEmpty();
        assertThat(at("2026-12-17T20:00:00")).contains(d17);
        assertThat(at("2026-12-17T23:59:00")).contains(d17);
        assertThat(at("2026-12-18T00:00:00")).contains(d17);
        assertThat(at("2026-12-18T05:59:59")).contains(d17);
        assertThat(at("2026-12-18T06:00:00")).isEmpty();
    }
}
