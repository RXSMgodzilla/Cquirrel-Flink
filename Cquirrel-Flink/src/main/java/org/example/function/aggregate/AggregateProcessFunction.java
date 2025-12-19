package org.example.function.aggregate;

import org.example.constant.OperationType;
import org.example.entity.LineItem;
import org.example.entity.Result;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import java.math.BigDecimal;

public class AggregateProcessFunction extends KeyedProcessFunction<String, LineItem, Result> {
    private ValueState<Result> resultState;

    @Override
    public void open(Configuration parameters) {
        resultState = getRuntimeContext().getState(new ValueStateDescriptor<>("result", Result.class));
    }

    @Override
    public void processElement(LineItem item, Context ctx, Collector<Result> out) throws Exception {
        if (resultState.value() == null) {
            resultState.update(new Result(item));
        }

        Result result = resultState.value();
        BigDecimal revenue = item.calculateRevenue();

        if (item.getOperationType() == OperationType.AGGREGATE) {
            result.addRevenue(revenue);
        } else if (item.getOperationType() == OperationType.AGGREGATE_DELETE) {
            result.subtractRevenue(revenue);
        }

        resultState.update(result);
        out.collect(result);
    }
}