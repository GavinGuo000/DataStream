-- ============================================================================
-- 02_seed_data.sql —— 验收演示种子数据（文档 14 节：模拟电商平台订单业务）
-- 由 scripts/init.sh 在链路就绪后灌入，触发 CDC 全链路流转。
-- ============================================================================
USE shop;

INSERT INTO regions (id, name, province) VALUES
    (1, '华东', '上海'), (2, '华北', '北京'), (3, '华南', '广东'),
    (4, '西南', '四川'), (5, '华中', '湖北')
ON DUPLICATE KEY UPDATE name = VALUES(name);

INSERT INTO users (id, name, phone, city, region_id, register_time) VALUES
    (1001, '张三', '13800000001', '上海', 1, '2025-12-01 08:00:00'),
    (1002, '李四', '13800000002', '北京', 2, '2025-12-02 09:00:00'),
    (1003, '王五', '13800000003', '深圳', 3, '2025-12-03 10:00:00'),
    (1004, '赵六', '13800000004', '成都', 4, '2025-12-04 11:00:00'),
    (1005, '钱七', '13800000005', '武汉', 5, '2025-12-05 12:00:00')
ON DUPLICATE KEY UPDATE name = VALUES(name);

INSERT INTO products (id, name, category, price) VALUES
    (2001, '轻薄笔记本 Pro 14', '数码', 5999.00),
    (2002, '无线降噪耳机', '数码', 899.00),
    (2003, '人体工学椅', '家居', 1299.00),
    (2004, '精品咖啡豆 1kg', '食品', 168.00),
    (2005, '智能手表 S2', '数码', 2499.00)
ON DUPLICATE KEY UPDATE name = VALUES(name);

-- 订单：覆盖多用户/多地区/多商品，并包含状态更新（UPDATE 事件）与脏数据场景
INSERT INTO orders (id, user_id, product_id, region_id, amount, quantity, status, order_time) VALUES
    (10001, 1001, 2001, 1, 5999.00, 1, 'PAID',      NOW(3)),
    (10002, 1002, 2002, 2, 899.00,  2, 'PAID',      NOW(3)),
    (10003, 1003, 2003, 3, 1299.00, 1, 'CREATED',   NOW(3)),
    (10004, 1001, 2004, 1, 336.00,  2, 'PAID',      NOW(3)),
    (10005, 1004, 2005, 4, 2499.00, 1, 'CREATED',   NOW(3)),
    (10006, 1005, 2001, 5, 5999.00, 1, 'PAID',      NOW(3)),
    (10007, 1002, 2004, 2, 168.00,  1, 'CREATED',   NOW(3)),
    (10008, 1003, 2002, 3, 899.00,  1, 'SHIPPED',   NOW(3))
ON DUPLICATE KEY UPDATE status = VALUES(status);

-- 模拟状态流转（UPDATE 变更事件，验证 CDC 捕获 UPDATE + 下游 upsert）
UPDATE orders SET status = 'PAID' WHERE id = 10003;
UPDATE orders SET status = 'SHIPPED' WHERE id = 10005;
