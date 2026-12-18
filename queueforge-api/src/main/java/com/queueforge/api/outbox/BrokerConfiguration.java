package com.queueforge.api.outbox;

import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.Declarables;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(BrokerRoutes.class)
@EnableScheduling
class BrokerConfiguration {
    @Bean
    Declarables jobTopology(BrokerRoutes routes) {
        var exchange = new DirectExchange(routes.exchange(), true, false);
        var queue = new Queue(routes.queue(), true);
        var deadExchange = new DirectExchange(routes.deadExchange(), true, false);
        var deadQueue = new Queue(routes.deadQueue(), true);
        return new Declarables(exchange, queue, BindingBuilder.bind(queue).to(exchange).with(routes.routingKey()),
                deadExchange, deadQueue, BindingBuilder.bind(deadQueue).to(deadExchange).with(routes.deadKey()));
    }
}
