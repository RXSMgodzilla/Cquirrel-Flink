package org.example.function.groupby;
import org.example.entity.LineItem;
import org.apache.flink.api.java.functions.KeySelector;

public class LineItemGroupBy implements KeySelector<LineItem, String> {
    @Override
    public String getKey(LineItem value) { return value.getKeyValue(); }
}