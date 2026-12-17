package com.pixwallet.accounts;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.pixwallet.accounts.pixkey.KeyType;
import com.pixwallet.accounts.pixkey.PixKeyNormalizer;
import org.junit.jupiter.api.Test;

class PixKeyNormalizerTest {
    @Test
    void email() {
        assertThat(PixKeyNormalizer.normalize(KeyType.EMAIL, "Ana@Mail.com ")).isEqualTo("ana@mail.com");
        assertThatThrownBy(() -> PixKeyNormalizer.normalize(KeyType.EMAIL, "nope"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void phoneFormatsConverge() {
        for (String raw : new String[] {"+55 (11) 98888-7777", "11988887777", "5511988887777"}) {
            assertThat(PixKeyNormalizer.normalize(KeyType.PHONE, raw)).isEqualTo("+5511988887777");
        }
        assertThatThrownBy(() -> PixKeyNormalizer.normalize(KeyType.PHONE, "1198888777"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void cpfAndRandom() {
        assertThat(PixKeyNormalizer.normalize(KeyType.CPF, "529.982.247-25")).isEqualTo("52998224725");
        assertThat(PixKeyNormalizer.normalize(KeyType.RANDOM, "6F9619FF-8B86-D011-B42D-00C04FC964FF"))
                .isEqualTo("6f9619ff-8b86-d011-b42d-00c04fc964ff");
        assertThatThrownBy(() -> PixKeyNormalizer.normalize(KeyType.RANDOM, "x"))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
