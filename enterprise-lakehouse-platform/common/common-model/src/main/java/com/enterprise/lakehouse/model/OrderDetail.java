package com.enterprise.lakehouse.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.io.Serializable;
import java.math.BigDecimal;

/**
 * 订单明细模型 —— Kafka topic {@code dwd.order_detail} 的 JSON 契约。
 *
 * <p>字段与 Iceberg 表 {@code lakehouse.dwd.dwd_order_detail} 一一对应，
 * 遵循文档第 5 节规范：包含业务主键、创建/更新时间、数据来源、采集时间、业务日期分区。
 *
 * <p>该类的核心作用是"契约文档化"：DWD 作业按此结构输出，
 * DWS / Spark / 测试代码按此结构消费。字段增删必须同步修改
 * sql/iceberg 建表脚本与本类（Schema Evolution 评审入口）。
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public class OrderDetail implements Serializable {

    private static final long serialVersionUID = 1L;

    /** 订单业务主键（MySQL orders.id，CDC 全链路保持一致，用于幂等去重） */
    @JsonProperty("order_id")
    private Long orderId;

    /** 下单用户 */
    @JsonProperty("user_id")
    private Long userId;

    /** 商品 */
    @JsonProperty("product_id")
    private Long productId;

    /** 收货地区（关联 dim_region） */
    @JsonProperty("region_id")
    private Integer regionId;

    /** 订单金额：DWD 层保证非空且 >= 0（清洗规则见 streaming-dwd） */
    @JsonProperty("amount")
    private BigDecimal amount;

    /** 购买数量 */
    @JsonProperty("quantity")
    private Integer quantity;

    /** 订单状态：CREATED / PAID / SHIPPED / CANCELLED */
    @JsonProperty("status")
    private String status;

    /** 下单时间（事件时间，Watermark 基于该字段） */
    @JsonProperty("order_time")
    private String orderTime;

    /** 业务侧最后更新时间 */
    @JsonProperty("update_time")
    private String updateTime;

    /** 数据来源，固定 mysql-cdc（文档 5 节：所有表须记录数据来源） */
    @JsonProperty("source_system")
    private String sourceSystem;

    /** 采集时间（Flink 处理时刻，用于延迟分析） */
    @JsonProperty("collect_time")
    private String collectTime;

    /** 业务日期分区 yyyy-MM-dd，由 order_time 派生 */
    @JsonProperty("dt")
    private String dt;

    // ------------------------------------------------------------------
    // getter / setter（Flink POJO / Jackson 序列化需要）
    // ------------------------------------------------------------------

    public Long getOrderId() {
        return orderId;
    }

    public void setOrderId(Long orderId) {
        this.orderId = orderId;
    }

    public Long getUserId() {
        return userId;
    }

    public void setUserId(Long userId) {
        this.userId = userId;
    }

    public Long getProductId() {
        return productId;
    }

    public void setProductId(Long productId) {
        this.productId = productId;
    }

    public Integer getRegionId() {
        return regionId;
    }

    public void setRegionId(Integer regionId) {
        this.regionId = regionId;
    }

    public BigDecimal getAmount() {
        return amount;
    }

    public void setAmount(BigDecimal amount) {
        this.amount = amount;
    }

    public Integer getQuantity() {
        return quantity;
    }

    public void setQuantity(Integer quantity) {
        this.quantity = quantity;
    }

    public String getStatus() {
        return status;
    }

    public void setStatus(String status) {
        this.status = status;
    }

    public String getOrderTime() {
        return orderTime;
    }

    public void setOrderTime(String orderTime) {
        this.orderTime = orderTime;
    }

    public String getUpdateTime() {
        return updateTime;
    }

    public void setUpdateTime(String updateTime) {
        this.updateTime = updateTime;
    }

    public String getSourceSystem() {
        return sourceSystem;
    }

    public void setSourceSystem(String sourceSystem) {
        this.sourceSystem = sourceSystem;
    }

    public String getCollectTime() {
        return collectTime;
    }

    public void setCollectTime(String collectTime) {
        this.collectTime = collectTime;
    }

    public String getDt() {
        return dt;
    }

    public void setDt(String dt) {
        this.dt = dt;
    }
}
