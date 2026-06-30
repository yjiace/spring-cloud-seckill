package com.smallyoung.seckill.common.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;

/**
 * MQ 异步下单消息体
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class SeckillOrderMessage implements Serializable {
    private String requestId;   // 唯一请求 ID（用于幂等消费）
    private Long userId;
    private Long skuId;
    private long createTime;
}
