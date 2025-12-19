package org.example;

import org.example.constant.FilePathConstants;
import org.example.entity.*;
import org.example.function.aggregate.AggregateProcessFunction;
import org.example.function.input.SplitStreamFunction;
import org.example.function.entity.*;
import org.example.function.groupby.*;
import org.example.function.sink.*;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.connector.file.src.reader.TextLineInputFormat;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class CquirrelJob {
    private static final String QUERY_TYPE = System.getProperty("query.type", "Q3");
    //private static final String QUERY_TYPE = "Q6";
    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        FileSource<String> source = FileSource
                .forRecordStreamFormat(new TextLineInputFormat(), new Path(FilePathConstants.TBL_FILE_PATH))
                .build();
        DataStream<String> rawStream = env.fromSource(source, WatermarkStrategy.noWatermarks(), "FileSource");

        SingleOutputStreamOperator<BaseEntity> splitStream = rawStream.process(new SplitStreamFunction())
                .setParallelism(1);

        DataStream<LineItem> lineItemStream = splitStream.getSideOutput(SplitStreamFunction.LINEITEM_TAG);

        if ("Q1".equals(QUERY_TYPE) || "Q6".equals(QUERY_TYPE)) {
            lineItemStream
                .keyBy(BaseEntity::getKeyValue)
                .process(new SimpleLineItemProcessFunction(QUERY_TYPE))
                .keyBy(BaseEntity::getKeyValue)
                .process(new AggregateProcessFunction())
                .addSink(new RevenueAggregateSink());
        } else if ("Q3".equals(QUERY_TYPE)) {
            DataStream<Customer> customerStream = splitStream.getSideOutput(SplitStreamFunction.CUSTOMER_TAG);
            DataStream<Orders> ordersStream = splitStream.getSideOutput(SplitStreamFunction.ORDERS_TAG);

            CustomerGroupBy custGroup = new CustomerGroupBy();
            OrdersGroupBy orderGroup = new OrdersGroupBy();

            customerStream.keyBy(custGroup)
                .process(new CustomerProcessFunction())
                .connect(ordersStream)
                .keyBy(custGroup, orderGroup)
                .process(new OrdersProcessFunction())
                .connect(lineItemStream)
                .keyBy(orderGroup, new LineItemGroupBy())
                .process(new LineItemProcessFunction())
                .keyBy(BaseEntity::getKeyValue)
                .process(new AggregateProcessFunction())
                .addSink(new RevenueAggregateSink());
        }

        env.execute("TPC-H " + QUERY_TYPE);
        AsyncFileWriterHandler.getInstance().stop();
    }
}