package com.smallyoung.seckill.core.service;

import com.smallyoung.seckill.core.mapper.OrderMapper;
import com.smallyoung.seckill.core.model.Order;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

/**
 * 【订单业务类】
 * 处理创建订单相关的持久化逻辑
 */
@Service
public class OrderService {
    
    @Autowired
    private OrderMapper orderMapper;

    /**
     * 创建秒杀订单并入库
     * 此方法由 RocketMQ 消费者在后台异步调用，从而避免直接阻塞用户的秒杀请求
     *
     * @param userId    下单的用户ID
     * @param skuId     购买的商品ID
     * @param requestId 唯一请求ID（由网关或秒杀服务生成，用于追踪）
     * @return 生成的订单实体
     */
    public Order createSeckillOrder(Long userId, Long skuId, String requestId) {
        Order order = new Order();
        order.setUserId(userId);
        order.setSkuId(skuId);
        // 生成简单的订单流水号（实际生产中可使用雪花算法 Snowflake）
        order.setOrderNo("ORDER" + System.currentTimeMillis() + userId);
        order.setStatus(1); // 订单状态: 1-成功 2-失败
        order.setCreateTime(System.currentTimeMillis());
        
        // 插入 PostgreSQL 数据库
        orderMapper.insert(order);
        return order;
    }
}
