package com.smallyoung.seckill.core.mq;

import com.smallyoung.seckill.common.model.SeckillOrderMessage;
import com.smallyoung.seckill.core.mapper.StockMapper;
import com.smallyoung.seckill.core.model.Order;
import com.smallyoung.seckill.core.service.OrderService;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.spring.annotation.ConsumeMode;
import org.apache.rocketmq.spring.annotation.MessageModel;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.concurrent.TimeUnit;

/**
 * 【RocketMQ 消费者：秒杀订单处理】
 * 职责：异步接收前面发出的秒杀成功消息，平滑地处理数据库的扣减和订单生成。
 * 真正起到“削峰填谷”作用的核心所在。
 */
@RocketMQMessageListener(
    topic = "seckill-order-topic",             // 监听的主题
    consumerGroup = "seckill-order-consumer-group", // 消费者组
    consumeMode = ConsumeMode.ORDERLY,         // 顺序消费模式：同一商品的订单严格按顺序处理
    messageModel = MessageModel.CLUSTERING     // 集群消费模式：一条消息只会被处理一次
)
@Service
@Slf4j
public class SeckillOrderConsumer implements RocketMQListener<SeckillOrderMessage> {

    @Autowired
    private OrderService orderService;

    @Autowired
    private StockMapper stockMapper;

    @Autowired
    private StringRedisTemplate redisTemplate;

    /**
     * 当接收到 MQ 消息时执行
     * 加入事务控制：要么库存和订单同时成功，要么同时回滚
     */
    @Override
    @Transactional(rollbackFor = Exception.class)
    public void onMessage(SeckillOrderMessage msg) {
        log.info("消费者开始处理秒杀订单消息, requestId={}", msg.getRequestId());

        /*
         * ① 消费端防重（幂等性控制）
         * 消息队列在极端情况下（如消费者宕机重启）可能会把同一条消息重复投递过来。
         * 我们在这里利用 Redis 检查该请求是否已被消费过。
         */
        String consumeKey = "seckill:consumed:" + msg.getRequestId();
        Boolean isFirst = redisTemplate.opsForValue()
            .setIfAbsent(consumeKey, "1", 24, TimeUnit.HOURS);
        if (Boolean.FALSE.equals(isFirst)) {
            log.warn("重复投递的消息，忽略处理。requestId={}", msg.getRequestId());
            return;
        }

        try {
            /*
             * ② 扣减 PostgreSQL 实际库存（最终的数据落库保障）
             * 这里调用的是利用了数据库【乐观锁】机制的 SQL，防线退守到数据库层。
             */
            int affected = stockMapper.deductStockWithOptimisticLock(msg.getSkuId(), 1);
            if (affected == 0) {
                // 如果数据库扣减失败（在我们的架构中极大概率不会发生，因为前面的 Redis 已经挡住了），
                // 抛出异常让 Spring 事务回滚，并且消息可以重试或进入死信队列。
                log.error("致命错误：PostgreSQL 库存扣减失败（可能发生数据错乱）, skuId={}", msg.getSkuId());
                throw new RuntimeException("库存扣减失败");
            }

            /*
             * ③ 创建真实订单记录并持久化到 PostgreSQL
             */
            Order order = orderService.createSeckillOrder(
                msg.getUserId(),
                msg.getSkuId(),
                msg.getRequestId()
            );

            /*
             * ④ 更新订单处理结果到 Redis 中
             * 因为前端正在疯狂轮询查询订单结果（通过 /seckill/result/{requestId} 接口），
             * 所以我们必须把成功的标志写在他们能立刻查到的地方（Redis）。
             */
            redisTemplate.opsForValue().set(
                "seckill:result:" + msg.getRequestId(),
                "ORDER_CREATED:" + order.getOrderNo(),
                1, TimeUnit.HOURS // 结果保留 1 小时即可
            );

            log.info("订单持久化落库成功, orderId={}", order.getOrderNo());

        } catch (Exception e) {
            // 如果消费处理中途发生了错误导致回滚，那么把 Redis 里的防重标记删掉，让 MQ 重试。
            redisTemplate.delete(consumeKey);
            throw e;
        }
    }
}
