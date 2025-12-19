package org.example.entity;

import org.example.constant.TpcHConstants;
import java.math.BigDecimal;

public class Result {
    private String orderKey;
    private String orderDate;
    private String shipPriority;
    private BigDecimal revenue;

    public Result(BaseEntity entity) {
        this.orderKey = entity.getFieldValue(TpcHConstants.FIELD_L_ORDERKEY);
        this.orderDate = entity.getFieldValue(TpcHConstants.FIELD_O_ORDERDATE);
        this.shipPriority = entity.getFieldValue(TpcHConstants.FIELD_O_SHIPPRIORITY);
        this.revenue = BigDecimal.ZERO;
    }

    public String getOrderKey() { return orderKey; }
    public String getOrderDate() { return orderDate; }
    public String getShipPriority() { return shipPriority; }
    public BigDecimal getRevenue() { return revenue; }

    public void addRevenue(BigDecimal amount) {
        this.revenue = this.revenue.add(amount);
    }

    public void subtractRevenue(BigDecimal amount) {
        this.revenue = this.revenue.subtract(amount);
    }

    @Override
    public String toString() {
        return String.format("%s|%s|%s|%.4f", orderKey, orderDate, shipPriority, revenue);
    }
}