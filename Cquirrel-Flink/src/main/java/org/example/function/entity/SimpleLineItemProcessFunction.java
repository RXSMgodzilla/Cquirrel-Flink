package org.example.function.entity;

import org.example.constant.OperationType;
import org.example.constant.TpcHConstants;
import org.example.entity.LineItem;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

public class SimpleLineItemProcessFunction extends KeyedProcessFunction<String, LineItem, LineItem> {
    private final String queryType;
    private static final String FIELD_L_QUANTITY = "l_quantity";

    public SimpleLineItemProcessFunction(String queryType) {
        this.queryType = queryType;
    }

    @Override
    public void processElement(LineItem item, Context ctx, Collector<LineItem> out) {
        if ("Q6".equals(queryType)) {
 
            String shipDate = item.getFieldValue(TpcHConstants.FIELD_L_SHIPDATE);
            if (shipDate == null || !shipDate.startsWith("1994")) {
                return;
            }


            String discountStr = item.getFieldValue(TpcHConstants.FIELD_L_DISCOUNT);
            String quantityStr = item.getFieldValue(FIELD_L_QUANTITY);


            if (discountStr == null || discountStr.isEmpty() || quantityStr == null || quantityStr.isEmpty()) {
                return; 
            }

            try {
                double discount = Double.parseDouble(discountStr);
                double quantity = Double.parseDouble(quantityStr);
            
                if (discount < 0.05 || discount > 0.07 || quantity >= 24) {
                    return;
                }

  
                double transformedDiscount = 1.0 - discount;
                item.setFieldValue(TpcHConstants.FIELD_L_DISCOUNT, String.valueOf(transformedDiscount));
            } catch (NumberFormatException e) {
             
                return; 
            }
        } else {
            if (!item.isShipDateAfterThreshold()) return;
        }

     
        OperationType op = item.getOperationType();
        if (op == OperationType.INSERT) {
            item.setOperationType(OperationType.AGGREGATE);
        } else if (op == OperationType.DELETE) {
            item.setOperationType(OperationType.AGGREGATE_DELETE);
        } else {
            return;
        }

      
        String groupKey = "Q6".equals(queryType) ? "TOTAL_REVENUE" : item.getFieldValue(TpcHConstants.FIELD_L_ORDERKEY);
        item.setKeyValue(groupKey);
        
        out.collect(item);
    }
}