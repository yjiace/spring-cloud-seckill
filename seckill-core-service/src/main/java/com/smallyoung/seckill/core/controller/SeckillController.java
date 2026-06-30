package com.smallyoung.seckill.core.controller;

import com.smallyoung.seckill.common.model.SeckillResult;
import com.smallyoung.seckill.core.service.SeckillService;
import com.smallyoung.seckill.core.service.StockRedisService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

/**
 * 【秒杀流量入口】
 * 秒杀系统对外的 HTTP 控制器
 * 提供：发起秒杀、查询结果、库存预热 三个关键接口
 */
@RestController
@RequestMapping("/seckill")
public class SeckillController {

    @Autowired
    private SeckillService seckillService;

    @Autowired
    private StockRedisService stockRedisService;

    @Autowired
    private StringRedisTemplate redisTemplate;

    /**
     * 发起秒杀请求
     * @param userId 参与秒杀的用户ID
     * @param skuId  参与秒杀的商品ID
     * @return SeckillResult (包含状态和排队ID)
     */
    @PostMapping("/do")
    public ResponseEntity<SeckillResult> doSeckill(@RequestParam("userId") Long userId, @RequestParam("skuId") Long skuId) {
        // 直接调用核心服务执行秒杀逻辑
        SeckillResult result = seckillService.doSeckill(userId, skuId);
        return ResponseEntity.ok(result);
    }

    /**
     * 前端轮询接口：查询秒杀（排队）结果
     * 由于秒杀是异步的，前端拿着 /do 接口返回的 requestId，每秒来查询一次结果
     * @param requestId 排队请求ID
     * @return SeckillResult (排队中、下单成功、或失败原因)
     */
    @GetMapping("/result/{requestId}")
    public ResponseEntity<SeckillResult> querySeckillResult(@PathVariable("requestId") String requestId) {
        // 从 Redis 中查询该请求的处理结果
        String key = "seckill:result:" + requestId;
        String result = redisTemplate.opsForValue().get(key);

        if (result == null) {
            // 如果 Redis 里没有查到结果，说明 MQ 还在排队处理中（尚未落库完成）
            return ResponseEntity.ok(SeckillResult.builder()
                .status("PROCESSING").message("订单处理中...").build());
        }

        if (result.startsWith("ORDER_CREATED:")) {
            // 消费者处理完毕并在 Redis 里写下了带有订单号的标记
            String orderNo = result.substring("ORDER_CREATED:".length());
            return ResponseEntity.ok(SeckillResult.builder()
                .status("SUCCESS").message("下单成功，订单号：" + orderNo).build());
        }

        // 处理失败（如：极端情况库存扣减失败抛出异常记录的结果）
        return ResponseEntity.ok(SeckillResult.fail(result));
    }

    /**
     * 运营接口：库存预热
     * 秒杀活动开始前，必须调用此接口将 PostgreSQL 里的库存量写入 Redis 中
     * @param skuId 商品ID
     * @param stock 预热库存数量
     */
    @GetMapping("/warmUp")
    public ResponseEntity<String> warmUp(@RequestParam("skuId") Long skuId, @RequestParam("stock") int stock) {
        stockRedisService.warmUpStock(skuId, stock);
        return ResponseEntity.ok("商品 " + skuId + " 库存预热完成，数量：" + stock);
    }
}
