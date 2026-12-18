package com.pixwallet.accounts;

import static org.assertj.core.api.Assertions.assertThat;

import com.pixwallet.accounts.account.Cnpj;
import org.junit.jupiter.api.Test;

class CnpjTest {
    @Test
    void validatesCheckDigits() {
        assertThat(Cnpj.isValid("11.222.333/0001-81")).isTrue();
        assertThat(Cnpj.isValid("11222333000181")).isTrue();
        assertThat(Cnpj.isValid("11222333000180")).isFalse();
        assertThat(Cnpj.isValid("00000000000000")).isFalse();
        assertThat(Cnpj.isValid("1122233300018")).isFalse();
        assertThat(Cnpj.isValid(null)).isFalse();
    }
}
