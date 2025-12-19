package org.example.function.entity;

import org.example.constant.OperationType;
import org.example.entity.LineItem;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

public class SimpleLineItemProcessFunction extends KeyedProcessFunction<String, LineItem, LineItem> {
    private final String queryType;
    public SimpleLineItemProcessFunction(String queryType) { this.queryType = queryType; }

    @Override
    public void processElement(LineItem item, Context ctx, Collector<LineItem> out) {

        String shipDate = item.getFieldValue("l_shipdate");
        String discountStr = item.getFieldValue("l_discount");
        String quantityStr = item.getFieldValue("l_quantity");


        if (shipDate == null || discountStr == null || quantityStr == null) return;

        try {
            double discount = Double.parseDouble(discountStr);
            double quantity = Double.parseDouble(quantityStr);

            if (!shipDate.startsWith("1994")) return;

            if (discount < 0.05 || discount > 0.07) return;

            if (quantity >= 24) return;


        } catch (Exception e) {
            return;
        }

        OperationType op = item.getOperationType();
        item.setOperationType(op == OperationType.INSERT ? OperationType.AGGREGATE : OperationType.AGGREGATE_DELETE);

        item.setKeyValue("TOTAL_REVENUE"); 
        
        out.collect(item);
    }
}
