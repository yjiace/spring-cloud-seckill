-- 创建数据库需在 psql 或 pgAdmin 的默认库(如 postgres)下执行
-- CREATE DATABASE seckill_demo;
-- \c seckill_demo

-- 库存表
CREATE TABLE seckill_stock (
  id BIGSERIAL PRIMARY KEY,
  sku_id BIGINT NOT NULL,
  stock INT NOT NULL DEFAULT 0,
  is_active SMALLINT NOT NULL DEFAULT 1,
  create_time TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  update_time TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE UNIQUE INDEX uk_sku_id ON seckill_stock (sku_id);

COMMENT ON TABLE seckill_stock IS '秒杀库存表';
COMMENT ON COLUMN seckill_stock.sku_id IS '商品ID';
COMMENT ON COLUMN seckill_stock.stock IS '库存数量';
COMMENT ON COLUMN seckill_stock.is_active IS '是否参与秒杀活动';

-- 订单表
CREATE TABLE seckill_order (
  id BIGSERIAL PRIMARY KEY,
  order_no VARCHAR(64) NOT NULL,
  user_id BIGINT NOT NULL,
  sku_id BIGINT NOT NULL,
  status SMALLINT NOT NULL DEFAULT 0,
  create_time BIGINT NOT NULL
);
CREATE UNIQUE INDEX uk_order_no ON seckill_order (order_no);
CREATE INDEX idx_user_id ON seckill_order (user_id);

COMMENT ON TABLE seckill_order IS '秒杀订单表';
COMMENT ON COLUMN seckill_order.order_no IS '订单号';
COMMENT ON COLUMN seckill_order.user_id IS '用户ID';
COMMENT ON COLUMN seckill_order.sku_id IS '商品ID';
COMMENT ON COLUMN seckill_order.status IS '订单状态: 1-成功 2-失败';
COMMENT ON COLUMN seckill_order.create_time IS '创建时间戳';

-- 插入测试数据
INSERT INTO seckill_stock (sku_id, stock, is_active) VALUES (1001, 1000, 1);
