package com.pixwallet.accounts;

import org.springframework.boot.jackson.autoconfigure.JsonMapperBuilderCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import tools.jackson.databind.cfg.CoercionAction;
import tools.jackson.databind.cfg.CoercionInputShape;

/** A JSON number/boolean must not be silently accepted where a string is expected (e.g. "cpf": 123). */
@Configuration
class StrictJsonConfig {
    @Bean
    JsonMapperBuilderCustomizer strictStrings() {
        return b -> b.withCoercionConfig(String.class, c -> c
                .setCoercion(CoercionInputShape.Integer, CoercionAction.Fail)
                .setCoercion(CoercionInputShape.Float, CoercionAction.Fail)
                .setCoercion(CoercionInputShape.Boolean, CoercionAction.Fail));
    }
}
