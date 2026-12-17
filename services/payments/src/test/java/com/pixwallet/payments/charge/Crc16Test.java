package com.pixwallet.payments.charge;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

class Crc16Test {
    @Test
    void checkValue() {
        assertThat(Crc16.ccittFalse("123456789".getBytes(StandardCharsets.US_ASCII))).isEqualTo(0x29B1);
    }
}
