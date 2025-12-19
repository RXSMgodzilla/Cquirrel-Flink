package org.example.function.entity;

import org.example.constant.OperationType;
import org.example.constant.TpcHConstants;
import org.example.entity.Customer;
import org.example.entity.Orders;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.util.Collector;
import java.util.HashSet;

public class OrdersProcessFunction extends KeyedCoProcessFunction<String, Customer, Orders, Orders> {
    private ValueState<HashSet<Orders>> aliveOrdersState;
    private ValueState<Integer> counterState;
    private ValueState<Customer> lastAliveCustomerState;

    @Override
    public void open(Configuration parameters) {

        aliveOrdersState = getRuntimeContext().getState(
            new ValueStateDescriptor<>("aliveOrders", TypeInformation.of(new TypeHint<HashSet<Orders>>() {}))
        );
        counterState = getRuntimeContext().getState(new ValueStateDescriptor<>("counter", Integer.class));
        lastAliveCustomerState = getRuntimeContext().getState(new ValueStateDescriptor<>("lastAliveCustomer", Customer.class));
    }

    @Override
    public void processElement1(Customer customer, Context ctx, Collector<Orders> out) throws Exception {
        initState();
        OperationType op = customer.getOperationType();
        
        if (op == OperationType.SET_ALIVE) {
            lastAliveCustomerState.update(customer);
            counterState.update(counterState.value() + 1);
            emitOrders(customer, OperationType.SET_ALIVE_RIGHT, out);
        } else if (op == OperationType.SET_DEAD) {
            lastAliveCustomerState.update(null);
            counterState.update(counterState.value() - 1);
            emitOrders(customer, OperationType.SET_DEAD_RIGHT, out);
        }
    }

    @Override
    public void processElement2(Orders orders, Context ctx, Collector<Orders> out) throws Exception {
        initState();
        if (!orders.isOrderDateBeforeThreshold()) return;

        OperationType op = orders.getOperationType();
        HashSet<Orders> storedOrders = aliveOrdersState.value();

        if (op == OperationType.INSERT) {
            storedOrders.add(orders);
            aliveOrdersState.update(storedOrders);
            if (counterState.value() > 0 && lastAliveCustomerState.value() != null) {
                emitSingleOrder(orders, lastAliveCustomerState.value(), OperationType.SET_ALIVE_RIGHT, out);
            }
        } else if (op == OperationType.DELETE) {
            if (counterState.value() > 0 && lastAliveCustomerState.value() != null) {
                emitSingleOrder(orders, lastAliveCustomerState.value(), OperationType.SET_DEAD_RIGHT, out);
            }
            storedOrders.remove(orders);
            aliveOrdersState.update(storedOrders);
        }
    }

    private void initState() throws Exception {
        if (counterState.value() == null) counterState.update(0);
        if (aliveOrdersState.value() == null) aliveOrdersState.update(new HashSet<>());
    }

    private void emitOrders(Customer customer, OperationType type, Collector<Orders> out) throws Exception {
        for (Orders o : aliveOrdersState.value()) {
            emitSingleOrder(o, customer, type, out);
        }
    }

    private void emitSingleOrder(Orders order, Customer customer, OperationType type, Collector<Orders> out) {
        Orders newOrder = new Orders();
        newOrder.mergeFields(order);
        newOrder.mergeFields(customer);
        newOrder.setOperationType(type);
        newOrder.setKeyValue(newOrder.getFieldValue(TpcHConstants.FIELD_O_ORDERKEY));
        out.collect(newOrder);
    }
}