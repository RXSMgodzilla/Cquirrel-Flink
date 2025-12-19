package org.example.function.groupby;
import org.example.entity.Orders;
import org.apache.flink.api.java.functions.KeySelector;

public class OrdersGroupBy implements KeySelector<Orders, String> {
    @Override
    public String getKey(Orders value) { return value.getKeyValue(); }
}