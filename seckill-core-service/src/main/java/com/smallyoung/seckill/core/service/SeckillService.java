package com.smallyoung.seckill.core.service;

import com.alibaba.csp.sentinel.annotation.SentinelResource;
import com.alibaba.csp.sentinel.slots.block.BlockException;
import com.smallyoung.seckill.common.model.SeckillOrderMessage;
import com.smallyoung.seckill.common.model.SeckillResult;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.producer.SendCallback;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * 【秒杀业务核心类】
 * 串联幂等校验、Redis 预扣库存以及 RocketMQ 异步发送。
 * 该类是整个系统中承受最高并发压力的“心脏”。
 */
@Service
@Slf4j
public class SeckillService {

    @Autowired
    private StockRedisService stockRedisService;

    @Autowired
    private RocketMQTemplate rocketMQTemplate;

    @Autowired
    private StringRedisTemplate redisTemplate;

    /**
     * 执行秒杀核心逻辑
     * @SentinelResource：方法级的 Sentinel 限流降级保护，指定 blockHandler 为被限流时的处理逻辑。
     * 
     * @param userId 用户ID
     * @param skuId 商品ID
     * @return 返回排队结果
     */
    @SentinelResource(value = "seckill", blockHandler = "seckillBlockHandler")
    public SeckillResult doSeckill(Long userId, Long skuId) {

        /*
         * ① 幂等性检查（防重入）
         * 同一用户对同一商品，只能秒杀一次。
         * 使用 Redis 的 setIfAbsent (SETNX) 原子操作，只有第一次请求能存入成功。
         * 存入有效期设置为 24 小时。
         */
        String userKey = "seckill:user:" + userId + ":" + skuId;
        Boolean isFirst = redisTemplate.opsForValue()
            .setIfAbsent(userKey, "1", 24, TimeUnit.HOURS);
        if (Boolean.FALSE.equals(isFirst)) {
            // 如果已经被设置过，说明已经来过了，直接拒绝
            return SeckillResult.fail("您已参与过该活动");
        }

        /*
         * ② Redis Lua 脚本原子预扣库存
         * 调用 Redis 扣减内存中的库存，不触碰数据库，这是速度极快的关键。
         */
        Long deducted = stockRedisService.preDeductStock(skuId);
        if (deducted == null || deducted == -1L) {
            // 返回 -1 说明 Redis 中根本没有预热这个商品
            redisTemplate.delete(userKey); // 回滚幂等标记，允许重试
            return SeckillResult.fail("商品不存在或未预热");
        } else if (deducted == 0L) {
            // 返回 0 说明库存被扣到 0 以下了（已售罄）
            redisTemplate.delete(userKey); // 回滚幂等标记
            return SeckillResult.fail("商品已售罄");
        }

        /*
         * ③ 预扣减成功，生成唯一的请求 ID (UUID)
         * 这个 ID 将贯穿 MQ 并在最后展示给前端，用于后续前端轮询查询订单是否最终创建成功。
         */
        String requestId = UUID.randomUUID().toString().replace("-", "");

        /*
         * ④ 发送 MQ 消息，进行异步下单
         * 不在这里写 PostgreSQL 订单，而是把抢购成功的消息扔给 RocketMQ。
         */
        SeckillOrderMessage msg = SeckillOrderMessage.builder()
            .requestId(requestId)
            .userId(userId)
            .skuId(skuId)
            .createTime(System.currentTimeMillis())
            .build();

        // 异步发送顺序消息。HashKey 为 skuId，保证同一商品的抢购消息按顺序进入同一个队列
        rocketMQTemplate.asyncSendOrderly(
            "seckill-order-topic",
            msg,
            String.valueOf(skuId),
            new SendCallback() {
                @Override
                public void onSuccess(SendResult sendResult) {
                    log.info("MQ 发送成功，准备异步落库。requestId={}", requestId);
                }
                
                @Override
                public void onException(Throwable e) {
                    /*
                     * 【极其关键的一步】
                     * 如果 RocketMQ 刚好因为网络波动挂了，消息没发出去，
                     * 那么此时 Redis 的库存已经被扣减了，但用户却没有订单（少卖）。
                     * 所以必须在这里把扣掉的 Redis 库存加回来！并清理防重标记。
                     */
                    log.error("MQ 发送失败，执行库存回滚！skuId={}", skuId, e);
                    stockRedisService.rollbackStock(skuId);
                    redisTemplate.delete(userKey);
                }
            }
        );

        // 立刻返回给前端“排队中”，绝不在此等待数据库操作结束
        return SeckillResult.queuing(requestId);
    }

    /**
     * Sentinel 限流降级兜底方法
     * 当流量超过系统阈值（或触发防刷规则）时，Sentinel 会自动抛出 BlockException 并进入此方法。
     * 直接返回友好的提示，不会报错崩溃。
     */
    public SeckillResult seckillBlockHandler(Long userId, Long skuId, BlockException ex) {
        log.warn("触发降级，秒杀接口被限流。userId={}, skuId={}", userId, skuId);
        return SeckillResult.fail("系统繁忙，请稍后重试");
    }
}
