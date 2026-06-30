package com.smallyoung.seckill.core.task;

import com.smallyoung.seckill.core.mapper.StockMapper;
import com.smallyoung.seckill.core.service.StockRedisService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * 【数据一致性兜底】
 * 库存定时校对任务。
 * 作用：在分布式架构中，网络问题、机器宕机等不可控因素随时可能发生。
 * 为防止 Redis 中的预扣库存和 PostgreSQL 中的真实库存出现长期不一致，我们开启此定时任务。
 */
@Component
@Slf4j
public class StockSyncTask {

    @Autowired
    private StockMapper stockMapper;

    @Autowired
    private StockRedisService stockRedisService;

    /**
     * @Scheduled 定时任务配置，fixedDelay 表示上一次执行结束后过多久再执行
     * 此处配置为每 5 分钟 (300,000毫秒) 触发一次扫描
     */
    @Scheduled(fixedDelay = 5 * 60 * 1000)
    public void syncStock() {
        // 1. 查询所有配置为“正在活动”状态的商品ID
        List<Long> activeSkuIds = stockMapper.findActiveSeckillSkuIds();

        for (Long skuId : activeSkuIds) {
            // 2. 分别获取它们在数据库和 Redis 中的库存
            int dbStock = stockMapper.getStock(skuId);
            int redisStock = stockRedisService.getStock(skuId);

            // 3. 对比：只有出现明显的不一致才发出告警，并强制以数据库为准（最终一致性）
            if (dbStock != redisStock) {
                log.warn("发现库存不一致告警！skuId={}, PostgreSQL_Stock={}, Redis_Stock={}", skuId, dbStock, redisStock);
                
                // 强制将 Redis 中的库存回拨为数据库中的真实库存
                // 注意：这里采用了一种简化的兜底处理方式。在极为严苛的金融级系统中，
                // 可能需要对比 MQ 中的未处理流水后再决定回拨。
                stockRedisService.resetStock(skuId, dbStock);
            }
        }
    }
}
