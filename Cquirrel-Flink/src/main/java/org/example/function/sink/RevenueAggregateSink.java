package org.example.function.sink;

import org.example.entity.Result;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.HashMap;
import java.util.Map;

public class RevenueAggregateSink extends RichSinkFunction<Result> {
    private Map<String, BigDecimal> aggregatedResults;
    private AsyncFileWriter asyncFileWriter;

    @Override
    public void open(Configuration parameters) {
        aggregatedResults = new HashMap<>();
        asyncFileWriter = AsyncFileWriterHandler.getInstance();
    }

    @Override
    public void invoke(Result result, Context context) {
        if (result == null) return;

        String key = String.format("%s|%s|%s", result.getOrderKey(), result.getOrderDate(), result.getShipPriority());
        BigDecimal revenue = result.getRevenue().setScale(4, RoundingMode.HALF_UP);
        aggregatedResults.put(key, revenue);
    }

    @Override
    public void close() throws Exception {
        super.close();
        asyncFileWriter.start();
        
        for (Map.Entry<String, BigDecimal> entry : aggregatedResults.entrySet()) {
            // 过滤掉负数和零（可选，或保留零）
            if (entry.getValue().compareTo(BigDecimal.ZERO) <= 0) continue;

            String[] keys = entry.getKey().split("\\|");
   
            if (keys.length >= 3) {
                String output = String.format("%s, %s, %s, %s", 
                    keys[0], keys[1], keys[2], 
                    entry.getValue().setScale(4, RoundingMode.HALF_UP).toPlainString());
                asyncFileWriter.enqueue(output);
            }
        }
    }
}