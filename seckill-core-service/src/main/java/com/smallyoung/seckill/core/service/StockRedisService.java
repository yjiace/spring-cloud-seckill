package com.smallyoung.seckill.core.service;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Service;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * 【Redis 库存处理核心服务】
 * 封装对 Redis 的操作。利用 Lua 脚本保证预扣库存的绝对原子性。
 * 防止高并发下的数据错乱和超卖现象发生。
 */
@Service
public class StockRedisService {

    @Autowired
    private StringRedisTemplate redisTemplate;

    /**
     * 【极其关键】预扣库存的 Lua 脚本。
     * 因为 Redis 执行 Lua 脚本时是原子的（单线程），中间不会被其他命令插入。
     * 逻辑说明：
     * 1. HGET 查询商品当前库存。
     * 2. 如果查不到（返回 nil），说明没预热该商品，返回 -1。
     * 3. 如果库存 <= 0，说明已经抢光了，返回 0。
     * 4. 如果有库存，HINCRBY 将其原子的减 1，然后返回 1 表示扣减成功。
     */
    private static final String DEDUCT_STOCK_LUA =
            "local stock = tonumber(redis.call('HGET', KEYS[1], 'stock')) \n" +
            "if stock == nil then return -1 end \n" +
            "if stock <= 0 then return 0 end \n" +
            "redis.call('HINCRBY', KEYS[1], 'stock', -1) \n" +
            "return 1";

    // 初始化 RedisScript 对象以供执行
    private final RedisScript<Long> deductScript =
            new DefaultRedisScript<>(DEDUCT_STOCK_LUA, Long.class);

    /**
     * 发起预扣库存请求
     * @param skuId 商品ID
     * @return 返回 1(成功), 0(售罄), -1(未预热)
     */
    public Long preDeductStock(Long skuId) {
        String key = "seckill:stock:" + skuId;
        // 传入包含 skuId 的 key，交由 Redis 服务端去原子执行上述 Lua 脚本
        return redisTemplate.execute(
            deductScript,
            Collections.singletonList(key)
        );
    }

    /**
     * 【运营预热接口使用】将数据库真实库存灌入 Redis 内存中
     * 
     * @param skuId 商品ID
     * @param stock 该商品的秒杀库存总量
     */
    public void warmUpStock(Long skuId, int stock) {
        String key = "seckill:stock:" + skuId;
        Map<String, String> stockInfo = new HashMap<>();
        stockInfo.put("stock", String.valueOf(stock));
        stockInfo.put("skuId", String.valueOf(skuId));
        
        // 存入 Redis Hash 结构中
        redisTemplate.opsForHash().putAll(key, stockInfo);
        // 为了防止 Redis 长期堆积脏数据，设置 2 小时后自动过期失效
        redisTemplate.expire(key, 2, TimeUnit.HOURS);
    }

    /**
     * 异常回滚补偿机制：加回库存
     * 当发送消息到 MQ 失败导致流程断裂时，必须补偿把刚才扣掉的库存加回去。
     */
    public void rollbackStock(Long skuId) {
        String key = "seckill:stock:" + skuId;
        redisTemplate.opsForHash().increment(key, "stock", 1);
    }

    /**
     * 查询 Redis 当前所剩库存（用于定时校对任务）
     */
    public int getStock(Long skuId) {
        String key = "seckill:stock:" + skuId;
        Object val = redisTemplate.opsForHash().get(key, "stock");
        return val == null ? 0 : Integer.parseInt(val.toString());
    }

    /**
     * 重置 Redis 库存数据为指定的数量（兜底校对）
     */
    public void resetStock(Long skuId, int stock) {
        String key = "seckill:stock:" + skuId;
        redisTemplate.opsForHash().put(key, "stock", String.valueOf(stock));
    }
}
