package com.hmdp.service.impl;

import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.config.QueueConfig;
import com.hmdp.dto.Result;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.service.IVoucherOrderService;
import com.hmdp.utils.RedisIdWorker;
import com.hmdp.utils.UserHolder;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.aop.framework.AopContext;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import javax.annotation.PostConstruct;
import javax.annotation.Resource;
import java.time.LocalDateTime;
import java.util.Collections;
import java.util.List;
import java.util.Set;

import static com.hmdp.utils.RedisConstants.SECKILL_STOCK_KEY;


@Slf4j
@Service
public class VoucherOrderServiceImpl extends ServiceImpl<VoucherOrderMapper, VoucherOrder> implements IVoucherOrderService {

    private static final Integer STATUS_UNPAID = 1;
    private static final Integer STATUS_PAID = 2;
    private static final Integer STATUS_CANCELLED = 4;
    private static final Integer PAY_TYPE_BALANCE = 1;
    private static final String PENDING_ORDER_KEY = "seckill:order:pending";
    private static final String PENDING_ORDER_RETRY_KEY = "seckill:order:pending:retry";
    private static final String PENDING_TIMEOUT_ORDER_RETRY_KEY = "seckill:order:timeout:pending:retry";
    private static final String ORDER_CREATE_CONFIRM_ID_PREFIX = "order:create:";
    private static final String ORDER_TIMEOUT_CONFIRM_ID_PREFIX = "order:timeout:";
    private static final String MESSAGE_TYPE_HEADER = "messageType";
    private static final String MESSAGE_TYPE_CREATE = "create";
    private static final String MESSAGE_TYPE_TIMEOUT = "timeout";
    private static final long MQ_RETRY_DELAY_MILLIS = 5000L;
    private static final int MQ_RETRY_BATCH_SIZE = 50;
    private static final int ORDER_CANCEL_COMPENSATE_BATCH_SIZE = 100;

    @Resource
    private ISeckillVoucherService seckillVoucherService;

    @Resource
    private RabbitTemplate rabbitTemplate;

    @Resource
    private RedisIdWorker redisIdWorker;

    @Resource
    private StringRedisTemplate stringRedisTemplate;

    @Resource
    private RedissonClient redissonClient;

    private static final DefaultRedisScript<Long> SECKILL_SCRIPT;

    static {
        SECKILL_SCRIPT = new DefaultRedisScript<>();
        SECKILL_SCRIPT.setLocation(new ClassPathResource("seckill.lua"));
        SECKILL_SCRIPT.setResultType(Long.class);
    }

    @Override
    public Result seckillVoucher(Long voucherId) {
        Long userId = UserHolder.getUser().getId();
        long orderId = redisIdWorker.nextId("order");
        Long result = stringRedisTemplate.execute(
                SECKILL_SCRIPT,
                Collections.emptyList(),
                voucherId.toString(), userId.toString(), String.valueOf(orderId), String.valueOf(System.currentTimeMillis())
        );
        int r = result == null ? -1 : result.intValue();
        if (r != 0) {
            if (r == 1) {
                return Result.fail("库存不足");
            }
            if (r == 2) {
                return Result.fail("不能重复下单");
            }
            return Result.fail("秒杀资格校验失败");
        }

        String message = stringRedisTemplate.<String, String>opsForHash().get(PENDING_ORDER_KEY, String.valueOf(orderId));
        if (message == null) {
            rollbackSeckillQualification(voucherId, userId);
            return Result.fail("订单消息生成失败");
        }
        sendOrderCreateMessage(orderId, message);
        return Result.ok(orderId);
    }

    @Override
    public void handleVoucherOrder(VoucherOrder voucherOrder) {
        Long userId = voucherOrder.getUserId();
        RLock lock = redissonClient.getLock("lock:order:" + userId);
        boolean isLock = lock.tryLock();
        if (!isLock) {
            log.error("获取用户订单锁失败，userId={}, orderId={}", userId, voucherOrder.getId());
            throw new IllegalStateException("获取用户订单锁失败");
        }
        try {
            ((IVoucherOrderService) AopContext.currentProxy()).createVoucherOrder(voucherOrder);
        } finally {
            lock.unlock();
        }
    }

    @Override
    @Transactional
    public void createVoucherOrder(VoucherOrder voucherOrder) {
        Long userId = voucherOrder.getUserId();
        Long voucherId = voucherOrder.getVoucherId();
        int count = query().eq("user_id", userId).eq("voucher_id", voucherId).count();
        if (count > 0) {
            log.warn("用户已存在秒杀订单，userId={}, voucherId={}", userId, voucherId);
            removePendingOrder(voucherOrder.getId());
            return;
        }

        boolean stockUpdated = seckillVoucherService
                .update()
                .setSql("stock = stock - 1")
                .eq("voucher_id", voucherId)
                .gt("stock", 0)
                .update();
        if (!stockUpdated) {
            rollbackSeckillQualification(voucherId, userId);
            removePendingOrder(voucherOrder.getId());
            log.warn("数据库库存扣减失败，userId={}, voucherId={}", userId, voucherId);
            return;
        }

        voucherOrder.setStatus(STATUS_UNPAID);
        voucherOrder.setPayType(voucherOrder.getPayType() == null ? PAY_TYPE_BALANCE : voucherOrder.getPayType());
        boolean orderSaved = save(voucherOrder);
        if (!orderSaved) {
            rollbackSeckillQualification(voucherId, userId);
            throw new IllegalStateException("保存秒杀订单失败");
        }

        registerAfterCommit(() -> {
            removePendingOrder(voucherOrder.getId());
            markTimeoutMessagePending(voucherOrder.getId(), 0L);
            sendOrderTimeoutMessage(voucherOrder.getId());
        });
    }

    @Override
    @Transactional
    public void cancelUnpaidOrder(Long orderId) {
        VoucherOrder order = getById(orderId);
        if (order == null) {
            log.warn("超时取消时订单不存在，orderId={}", orderId);
            removePendingTimeoutOrder(orderId);
            return;
        }
        if (!STATUS_UNPAID.equals(order.getStatus())) {
            log.info("订单无需取消，orderId={}, status={}", orderId, order.getStatus());
            removePendingTimeoutOrder(orderId);
            return;
        }

        boolean updated = update()
                .set("status", STATUS_CANCELLED)
                .set("update_time", LocalDateTime.now())
                .eq("id", orderId)
                .eq("status", STATUS_UNPAID)
                .update();
        if (!updated) {
            log.info("订单状态已变化，取消结束，orderId={}", orderId);
            removePendingTimeoutOrder(orderId);
            return;
        }

        boolean stockRollback = seckillVoucherService.update()
                .setSql("stock = stock + 1")
                .eq("voucher_id", order.getVoucherId())
                .update();
        if (!stockRollback) {
            throw new IllegalStateException("恢复秒杀券库存失败");
        }

        rollbackSeckillQualification(order.getVoucherId(), order.getUserId());
        removePendingTimeoutOrder(orderId);
        log.info("超时未支付订单已取消，orderId={}, voucherId={}, userId={}", orderId, order.getVoucherId(), order.getUserId());
    }

    @Override
    @Transactional
    public Result payOrder(Long orderId) {
        Long userId = UserHolder.getUser().getId();
        VoucherOrder order = query().eq("id", orderId).eq("user_id", userId).one();
        if (order == null) {
            return Result.fail("订单不存在");
        }
        if (!STATUS_UNPAID.equals(order.getStatus())) {
            return Result.fail("订单状态不可支付");
        }

        boolean updated = update()
                .set("status", STATUS_PAID)
                .set("pay_time", LocalDateTime.now())
                .set("update_time", LocalDateTime.now())
                .eq("id", orderId)
                .eq("status", STATUS_UNPAID)
                .update();
        if (!updated) {
            return Result.fail("支付失败，订单状态已变化");
        }
        removePendingTimeoutOrder(orderId);
        return Result.ok();
    }

    @PostConstruct
    public void initRabbitTemplateCallback() {
        rabbitTemplate.setConfirmCallback((correlationData, ack, cause) -> {
            if (correlationData == null || correlationData.getId() == null) {
                return;
            }
            String correlationId = correlationData.getId();
            Long createOrderId = parseConfirmId(correlationId, ORDER_CREATE_CONFIRM_ID_PREFIX);
            if (createOrderId != null) {
                if (ack) {
                    stringRedisTemplate.opsForZSet().remove(PENDING_ORDER_RETRY_KEY, String.valueOf(createOrderId));
                    return;
                }
                log.error("创建订单消息未到达交换机，orderId={}, cause={}", createOrderId, cause);
                reschedulePendingOrder(createOrderId, 0L);
                return;
            }

            Long timeoutOrderId = parseConfirmId(correlationId, ORDER_TIMEOUT_CONFIRM_ID_PREFIX);
            if (timeoutOrderId == null) {
                return;
            }
            if (ack) {
                stringRedisTemplate.opsForZSet().remove(PENDING_TIMEOUT_ORDER_RETRY_KEY, String.valueOf(timeoutOrderId));
                return;
            }
            log.error("订单超时消息未到达交换机，orderId={}, cause={}", timeoutOrderId, cause);
            markTimeoutMessagePending(timeoutOrderId, 0L);
        });
        rabbitTemplate.setReturnCallback((message, replyCode, replyText, exchange, routingKey) -> {
            String messageType = message.getMessageProperties().getHeader(MESSAGE_TYPE_HEADER);
            String orderId = message.getMessageProperties().getHeader("orderId");
            if (orderId == null) {
                log.error("订单消息无法路由到队列，replyCode={}, replyText={}, exchange={}, routingKey={}",
                        replyCode, replyText, exchange, routingKey);
                return;
            }
            log.error("订单消息无法路由到队列，messageType={}, orderId={}, replyCode={}, replyText={}, exchange={}, routingKey={}",
                    messageType, orderId, replyCode, replyText, exchange, routingKey);
            if (MESSAGE_TYPE_TIMEOUT.equals(messageType)) {
                markTimeoutMessagePending(Long.valueOf(orderId), 0L);
                return;
            }
            reschedulePendingOrder(Long.valueOf(orderId), 0L);
        });
    }

    @Scheduled(fixedDelay = 5000)
    public void resendPendingOrderCreateMessages() {
        long now = System.currentTimeMillis();
        Set<String> orderIds = stringRedisTemplate.opsForZSet()
                .rangeByScore(PENDING_ORDER_RETRY_KEY, 0, now, 0, MQ_RETRY_BATCH_SIZE);
        if (orderIds == null || orderIds.isEmpty()) {
            return;
        }
        for (String orderId : orderIds) {
            String message = stringRedisTemplate.<String, String>opsForHash().get(PENDING_ORDER_KEY, orderId);
            if (message == null) {
                stringRedisTemplate.opsForZSet().remove(PENDING_ORDER_RETRY_KEY, orderId);
                continue;
            }
            sendOrderCreateMessage(Long.valueOf(orderId), message);
        }
    }

    @Scheduled(fixedDelay = 5000)
    public void resendPendingOrderTimeoutMessages() {
        long now = System.currentTimeMillis();
        Set<String> orderIds = stringRedisTemplate.opsForZSet()
                .rangeByScore(PENDING_TIMEOUT_ORDER_RETRY_KEY, 0, now, 0, MQ_RETRY_BATCH_SIZE);
        if (orderIds == null || orderIds.isEmpty()) {
            return;
        }
        for (String orderId : orderIds) {
            VoucherOrder order = getById(Long.valueOf(orderId));
            if (order == null || !STATUS_UNPAID.equals(order.getStatus())) {
                stringRedisTemplate.opsForZSet().remove(PENDING_TIMEOUT_ORDER_RETRY_KEY, orderId);
                continue;
            }
            sendOrderTimeoutMessage(Long.valueOf(orderId));
        }
    }

    @Scheduled(fixedDelay = 60000)
    public void compensateExpiredUnpaidOrders() {
        LocalDateTime expireTime = LocalDateTime.now().minusNanos(QueueConfig.ORDER_PAY_TIMEOUT_MILLIS * 1000000L);
        List<VoucherOrder> expiredOrders = query()
                .select("id")
                .eq("status", STATUS_UNPAID)
                .le("create_time", expireTime)
                .last("limit " + ORDER_CANCEL_COMPENSATE_BATCH_SIZE)
                .list();
        if (expiredOrders == null || expiredOrders.isEmpty()) {
            return;
        }
        for (VoucherOrder order : expiredOrders) {
            try {
                ((IVoucherOrderService) AopContext.currentProxy()).cancelUnpaidOrder(order.getId());
            } catch (Exception e) {
                log.error("补偿取消超时未支付订单失败，orderId={}", order.getId(), e);
            }
        }
    }

    private void sendOrderCreateMessage(Long orderId, String message) {
        try {
            reschedulePendingOrder(orderId, MQ_RETRY_DELAY_MILLIS);
            CorrelationData correlationData = new CorrelationData(ORDER_CREATE_CONFIRM_ID_PREFIX + orderId);
            rabbitTemplate.convertAndSend(
                    QueueConfig.ORDER_CREATE_EXCHANGE,
                    QueueConfig.ORDER_CREATE_ROUTING_KEY,
                    message,
                    msg -> {
                        msg.getMessageProperties().setHeader("orderId", String.valueOf(orderId));
                        msg.getMessageProperties().setHeader(MESSAGE_TYPE_HEADER, MESSAGE_TYPE_CREATE);
                        msg.getMessageProperties().setDeliveryMode(MessageDeliveryMode.PERSISTENT);
                        return msg;
                    },
                    correlationData
            );
        } catch (Exception e) {
            log.error("发送创建订单消息异常，orderId={}", orderId, e);
            reschedulePendingOrder(orderId, 0L);
        }
    }

    private void sendOrderTimeoutMessage(Long orderId) {
        try {
            markTimeoutMessagePending(orderId, MQ_RETRY_DELAY_MILLIS);
            CorrelationData correlationData = new CorrelationData(ORDER_TIMEOUT_CONFIRM_ID_PREFIX + orderId);
            rabbitTemplate.convertAndSend(
                    QueueConfig.ORDER_TIMEOUT_EXCHANGE,
                    QueueConfig.ORDER_TIMEOUT_ROUTING_KEY,
                    String.valueOf(orderId),
                    msg -> {
                        msg.getMessageProperties().setHeader("orderId", String.valueOf(orderId));
                        msg.getMessageProperties().setHeader(MESSAGE_TYPE_HEADER, MESSAGE_TYPE_TIMEOUT);
                        msg.getMessageProperties().setDeliveryMode(MessageDeliveryMode.PERSISTENT);
                        return msg;
                    },
                    correlationData
            );
        } catch (Exception e) {
            log.error("发送订单超时消息异常，orderId={}", orderId, e);
            markTimeoutMessagePending(orderId, 0L);
        }
    }

    private Long parseConfirmId(String correlationId, String prefix) {
        if (!correlationId.startsWith(prefix)) {
            return null;
        }
        try {
            return Long.valueOf(correlationId.substring(prefix.length()));
        } catch (NumberFormatException e) {
            log.error("消息确认ID格式错误，correlationId={}", correlationId, e);
            return null;
        }
    }

    private void reschedulePendingOrder(Long orderId, long delayMillis) {
        stringRedisTemplate.opsForZSet().add(
                PENDING_ORDER_RETRY_KEY,
                String.valueOf(orderId),
                System.currentTimeMillis() + delayMillis
        );
    }

    private void markTimeoutMessagePending(Long orderId, long delayMillis) {
        stringRedisTemplate.opsForZSet().add(
                PENDING_TIMEOUT_ORDER_RETRY_KEY,
                String.valueOf(orderId),
                System.currentTimeMillis() + delayMillis
        );
    }

    private void removePendingOrder(Long orderId) {
        stringRedisTemplate.opsForHash().delete(PENDING_ORDER_KEY, String.valueOf(orderId));
        stringRedisTemplate.opsForZSet().remove(PENDING_ORDER_RETRY_KEY, String.valueOf(orderId));
    }

    private void removePendingTimeoutOrder(Long orderId) {
        stringRedisTemplate.opsForZSet().remove(PENDING_TIMEOUT_ORDER_RETRY_KEY, String.valueOf(orderId));
    }

    private void rollbackSeckillQualification(Long voucherId, Long userId) {
        stringRedisTemplate.opsForValue().increment(SECKILL_STOCK_KEY + voucherId);
        stringRedisTemplate.opsForSet().remove("seckill:order:" + voucherId, userId.toString());
    }

    private void registerAfterCommit(Runnable action) {
        if (!TransactionSynchronizationManager.isSynchronizationActive()) {
            action.run();
            return;
        }
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                action.run();
            }
        });
    }
}
