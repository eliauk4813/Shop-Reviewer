package com.hmdp.config;

import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.HashMap;
import java.util.Map;

@Configuration
public class QueueConfig {

    private QueueConfig() {
    }

    public static final String ORDER_CREATE_EXCHANGE = "voucher.order.create.exchange";
    public static final String ORDER_CREATE_QUEUE = "voucher.order.create.queue";
    public static final String ORDER_CREATE_ROUTING_KEY = "voucher.order.create";

    public static final String ORDER_TIMEOUT_EXCHANGE = "voucher.order.timeout.exchange";
    public static final String ORDER_TIMEOUT_QUEUE = "voucher.order.timeout.queue";
    public static final String ORDER_TIMEOUT_ROUTING_KEY = "voucher.order.timeout";
    public static final Integer ORDER_PAY_TIMEOUT_MILLIS = 15 * 60 * 1000;

    public static final String ORDER_TIMEOUT_DEAD_LETTER_EXCHANGE = "voucher.order.timeout.dlx";
    public static final String ORDER_TIMEOUT_DEAD_QUEUE = "voucher.order.timeout.dead.queue";
    public static final String ORDER_TIMEOUT_DEAD_ROUTING_KEY = "voucher.order.timeout.dead";

    @Bean("orderCreateExchange")
    public DirectExchange orderCreateExchange() {
        return new DirectExchange(ORDER_CREATE_EXCHANGE, true, false);
    }

    @Bean("orderTimeoutExchange")
    public DirectExchange orderTimeoutExchange() {
        return new DirectExchange(ORDER_TIMEOUT_EXCHANGE, true, false);
    }

    @Bean("orderTimeoutDeadLetterExchange")
    public DirectExchange orderTimeoutDeadLetterExchange() {
        return new DirectExchange(ORDER_TIMEOUT_DEAD_LETTER_EXCHANGE, true, false);
    }

    @Bean("orderCreateQueue")
    public Queue orderCreateQueue() {
        return QueueBuilder.durable(ORDER_CREATE_QUEUE).build();
    }

    @Bean("orderTimeoutQueue")
    public Queue orderTimeoutQueue() {
        Map<String, Object> arguments = new HashMap<>();
        arguments.put("x-dead-letter-exchange", ORDER_TIMEOUT_DEAD_LETTER_EXCHANGE);
        arguments.put("x-dead-letter-routing-key", ORDER_TIMEOUT_DEAD_ROUTING_KEY);
        arguments.put("x-message-ttl", ORDER_PAY_TIMEOUT_MILLIS);
        return QueueBuilder.durable(ORDER_TIMEOUT_QUEUE)
                .withArguments(arguments)
                .build();
    }

    @Bean("orderTimeoutDeadQueue")
    public Queue orderTimeoutDeadQueue() {
        return QueueBuilder.durable(ORDER_TIMEOUT_DEAD_QUEUE).build();
    }

    @Bean
    public Binding orderCreateBinding(@Qualifier("orderCreateQueue") Queue orderCreateQueue,
                                      @Qualifier("orderCreateExchange") DirectExchange orderCreateExchange) {
        return BindingBuilder.bind(orderCreateQueue).to(orderCreateExchange).with(ORDER_CREATE_ROUTING_KEY);
    }

    @Bean
    public Binding orderTimeoutBinding(@Qualifier("orderTimeoutQueue") Queue orderTimeoutQueue,
                                       @Qualifier("orderTimeoutExchange") DirectExchange orderTimeoutExchange) {
        return BindingBuilder.bind(orderTimeoutQueue).to(orderTimeoutExchange).with(ORDER_TIMEOUT_ROUTING_KEY);
    }

    @Bean
    public Binding orderTimeoutDeadBinding(@Qualifier("orderTimeoutDeadQueue") Queue orderTimeoutDeadQueue,
                                           @Qualifier("orderTimeoutDeadLetterExchange") DirectExchange orderTimeoutDeadLetterExchange) {
        return BindingBuilder.bind(orderTimeoutDeadQueue)
                .to(orderTimeoutDeadLetterExchange)
                .with(ORDER_TIMEOUT_DEAD_ROUTING_KEY);
    }
}
