package org.example.function.entity;

import org.example.constant.OperationType;
import org.example.constant.TpcHConstants;
import org.example.entity.LineItem;
import org.example.entity.Orders;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.util.Collector;
import java.util.HashSet;


public class LineItemProcessFunction extends KeyedCoProcessFunction<String, Orders, LineItem, LineItem> {
    private ValueState<HashSet<LineItem>> aliveLineItemsState;
    private ValueState<Integer> counterState;
    private ValueState<Orders> lastAliveOrderState;

    @Override
    public void open(Configuration parameters) {
        aliveLineItemsState = getRuntimeContext().getState(
            new ValueStateDescriptor<>("aliveLineItems", TypeInformation.of(new TypeHint<HashSet<LineItem>>() {}))
        );
        counterState = getRuntimeContext().getState(new ValueStateDescriptor<>("counter", Integer.class));
        lastAliveOrderState = getRuntimeContext().getState(new ValueStateDescriptor<>("lastAliveOrder", Orders.class));
    }

    @Override
    public void processElement1(Orders order, Context ctx, Collector<LineItem> out) throws Exception {
        initState();
        OperationType op = order.getOperationType();
        if (op == OperationType.SET_ALIVE_RIGHT) {
            lastAliveOrderState.update(order);
            counterState.update(counterState.value() + 1);
            emitLineItems(order, OperationType.AGGREGATE, out);
        } else if (op == OperationType.SET_DEAD_RIGHT) {
            lastAliveOrderState.update(null);
            counterState.update(counterState.value() - 1);
            emitLineItems(order, OperationType.AGGREGATE_DELETE, out);
        }
    }

    @Override
    public void processElement2(LineItem item, Context ctx, Collector<LineItem> out) throws Exception {
        initState();
        if (!item.isShipDateAfterThreshold()) return;
        OperationType op = item.getOperationType();
        HashSet<LineItem> storedItems = aliveLineItemsState.value();
        
        if (op == OperationType.INSERT) {
            storedItems.add(item);
            aliveLineItemsState.update(storedItems);
            if (counterState.value() > 0 && lastAliveOrderState.value() != null) {
                emitSingleLineItem(item, lastAliveOrderState.value(), OperationType.AGGREGATE, out);
            }
        } else if (op == OperationType.DELETE) {
            if (counterState.value() > 0 && lastAliveOrderState.value() != null) {
                emitSingleLineItem(item, lastAliveOrderState.value(), OperationType.AGGREGATE_DELETE, out);
            }
            storedItems.remove(item);
            aliveLineItemsState.update(storedItems);
        }
    }

    private void initState() throws Exception {
        if (counterState.value() == null) counterState.update(0);
        if (aliveLineItemsState.value() == null) aliveLineItemsState.update(new HashSet<>());
    }

    private void emitLineItems(Orders order, OperationType type, Collector<LineItem> out) throws Exception {
        for (LineItem item : aliveLineItemsState.value()) {
            emitSingleLineItem(item, order, type, out);
        }
    }

    private void emitSingleLineItem(LineItem item, Orders order, OperationType type, Collector<LineItem> out) {
        LineItem newItem = new LineItem();
        newItem.mergeFields(item);
        newItem.mergeFields(order);
        newItem.setOperationType(type);
    
        String key = newItem.getFieldValue(TpcHConstants.FIELD_L_ORDERKEY) + "|" +
                     newItem.getFieldValue(TpcHConstants.FIELD_O_ORDERDATE) + "|" +
                     newItem.getFieldValue(TpcHConstants.FIELD_O_SHIPPRIORITY);
        newItem.setKeyValue(key);
        out.collect(newItem);
    }
}