package com.smallyoung.seckill.core.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.smallyoung.seckill.core.model.Order;
import org.apache.ibatis.annotations.Mapper;

@Mapper
public interface OrderMapper extends BaseMapper<Order> {
}
