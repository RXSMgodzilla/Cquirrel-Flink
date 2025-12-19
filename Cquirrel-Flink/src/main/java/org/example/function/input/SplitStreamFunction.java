package org.example.function.input;

import org.example.constant.OperationType;
import org.example.constant.TpcHConstants;
import org.example.entity.*;
import org.example.exception.DataFormatException;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class SplitStreamFunction extends ProcessFunction<String, BaseEntity> {
    private static final Logger logger = LoggerFactory.getLogger(SplitStreamFunction.class);

    public static final OutputTag<Customer> CUSTOMER_TAG = new OutputTag<>("customer") {};
    public static final OutputTag<Orders> ORDERS_TAG = new OutputTag<>("orders") {};
    public static final OutputTag<LineItem> LINEITEM_TAG = new OutputTag<>("lineitem") {};

    @Override
    public void processElement(String value, Context ctx, Collector<BaseEntity> out) {
        if (value == null || value.trim().isEmpty()) return;

        try {
            String[] parts = value.split("\\|");
            if (parts.length < 2) throw new DataFormatException("Invalid format: " + value);

            String operation = parts[0];
            String tableName = parts[1];
            String[] entityFields = new String[parts.length - 1];
            System.arraycopy(parts, 1, entityFields, 0, entityFields.length);

            BaseEntity entity;
            if (TpcHConstants.TABLE_CUSTOMER.equalsIgnoreCase(tableName)) {
                entity = new Customer(entityFields);
            } else if (TpcHConstants.TABLE_ORDERS.equalsIgnoreCase(tableName)) {
                entity = new Orders(entityFields);
            } else if (TpcHConstants.TABLE_LINEITEM.equalsIgnoreCase(tableName)) {
                entity = new LineItem(entityFields);
            } else {
                return; 
            }

            if (TpcHConstants.OPERATION_INSERT.equalsIgnoreCase(operation)) {
                entity.setOperationType(OperationType.INSERT);
            } else if (TpcHConstants.OPERATION_DELETE.equalsIgnoreCase(operation)) {
                entity.setOperationType(OperationType.DELETE);
            } else {
                return;
            }

            if (entity instanceof Customer) ctx.output(CUSTOMER_TAG, (Customer) entity);
            else if (entity instanceof Orders) ctx.output(ORDERS_TAG, (Orders) entity);
            else if (entity instanceof LineItem) ctx.output(LINEITEM_TAG, (LineItem) entity);

        } catch (Exception e) {
            logger.error("Error splitting data: {}", value, e);
        }
    }
}