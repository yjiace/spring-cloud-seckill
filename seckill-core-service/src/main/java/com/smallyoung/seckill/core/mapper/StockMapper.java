package com.smallyoung.seckill.core.mapper;

import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Update;
import org.apache.ibatis.annotations.Select;
import java.util.List;

@Mapper
public interface StockMapper {

    @Update("UPDATE seckill_stock SET stock = stock - #{count} " +
            "WHERE sku_id = #{skuId} AND stock >= #{count}")
    int deductStockWithOptimisticLock(
        @Param("skuId") Long skuId,
        @Param("count") int count
    );

    @Select("SELECT stock FROM seckill_stock WHERE sku_id = #{skuId}")
    int getStock(@Param("skuId") Long skuId);
    
    @Select("SELECT sku_id FROM seckill_stock WHERE is_active = 1")
    List<Long> findActiveSeckillSkuIds();
}
