package org.example.function.entity;

import org.example.constant.OperationType;
import org.example.constant.TpcHConstants;
import org.example.entity.Customer;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

public class CustomerProcessFunction extends KeyedProcessFunction<String, Customer, Customer> {
    @Override
    public void processElement(Customer customer, Context ctx, Collector<Customer> out) {
        if (customer.isAutomobileSegment()) {
            if (customer.getOperationType() == OperationType.INSERT) {
                customer.setOperationType(OperationType.SET_ALIVE);
            } else if (customer.getOperationType() == OperationType.DELETE) {
                customer.setOperationType(OperationType.SET_DEAD);
            }
            customer.setKeyValue(customer.getFieldValue(TpcHConstants.FIELD_C_CUSTKEY));
            out.collect(customer);
        }
    }
}