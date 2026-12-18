package com.queueforge.api.outbox;

import jakarta.validation.constraints.NotBlank;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties("queueforge.rabbit")
public record BrokerRoutes(@NotBlank String exchange, @NotBlank String queue, @NotBlank String routingKey,
                           @NotBlank String deadExchange, @NotBlank String deadQueue, @NotBlank String deadKey) {
}
