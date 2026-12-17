package com.pixwallet.accounts;

import static org.assertj.core.api.Assertions.assertThat;

import com.pixwallet.accounts.account.Cpf;
import org.junit.jupiter.api.Test;

class CpfTest {
    @Test
    void validatesCheckDigits() {
        assertThat(Cpf.isValid("529.982.247-25")).isTrue();
        assertThat(Cpf.isValid("52998224724")).isFalse();
        assertThat(Cpf.isValid("111.111.111-11")).isFalse();
        assertThat(Cpf.isValid("123")).isFalse();
        assertThat(Cpf.isValid(null)).isFalse();
    }
}
