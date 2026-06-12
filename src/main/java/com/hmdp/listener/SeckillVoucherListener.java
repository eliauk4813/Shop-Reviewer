package com.hmdp.listener;

import cn.hutool.json.JSONUtil;
import com.hmdp.config.QueueConfig;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.service.IVoucherOrderService;
import com.rabbitmq.client.Channel;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

import javax.annotation.Resource;
import java.io.IOException;

@Component
@Slf4j
public class SeckillVoucherListener {

    @Resource
    private IVoucherOrderService voucherOrderService;

    @RabbitListener(queues = QueueConfig.ORDER_CREATE_QUEUE)
    public void handleCreateOrderMessage(String message, Message amqpMessage, Channel channel) throws IOException {
        long deliveryTag = amqpMessage.getMessageProperties().getDeliveryTag();
        try {
            VoucherOrder voucherOrder = JSONUtil.toBean(message, VoucherOrder.class);
            log.info("收到创建秒杀订单消息，orderId={}, voucherId={}, userId={}",
                    voucherOrder.getId(), voucherOrder.getVoucherId(), voucherOrder.getUserId());
            voucherOrderService.handleVoucherOrder(voucherOrder);
            channel.basicAck(deliveryTag, false);
        } catch (Exception e) {
            log.error("处理创建秒杀订单消息失败，message={}", message, e);
            channel.basicNack(deliveryTag, false, true);
        }
    }

    @RabbitListener(queues = QueueConfig.ORDER_TIMEOUT_DEAD_QUEUE)
    public void handleOrderTimeoutMessage(String message, Message amqpMessage, Channel channel) throws IOException {
        long deliveryTag = amqpMessage.getMessageProperties().getDeliveryTag();
        try {
            Long orderId = Long.valueOf(message);
            log.info("收到超时取消消息，orderId={}", orderId);
            voucherOrderService.cancelUnpaidOrder(orderId);
            channel.basicAck(deliveryTag, false);
        } catch (Exception e) {
            log.error("处理超时取消消息失败，message={}", message, e);
            channel.basicNack(deliveryTag, false, true);
        }
    }
}
