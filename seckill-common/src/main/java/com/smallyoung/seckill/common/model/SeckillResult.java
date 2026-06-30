package com.smallyoung.seckill.common.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;

/**
 * 秒杀结果返回对象
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class SeckillResult implements Serializable {
    // 状态：SUCCESS(成功) / FAIL(失败) / QUEUING(排队中) / PROCESSING(处理中)
    private String status;
    private String message;
    // 排队时的请求 ID，用于轮询订单结果
    private String requestId;

    public static SeckillResult queuing(String requestId) {
        return SeckillResult.builder()
                .status("QUEUING")
                .message("秒杀成功，正在创建订单...")
                .requestId(requestId)
                .build();
    }

    public static SeckillResult fail(String message) {
        return SeckillResult.builder()
                .status("FAIL")
                .message(message)
                .build();
    }
}
