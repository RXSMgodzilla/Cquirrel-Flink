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
    

    private static final String QUERY_TYPE = "Q6";

    @Override
    public void open(Configuration parameters) {
        aggregatedResults = new HashMap<>();
        asyncFileWriter = AsyncFileWriterHandler.getInstance();
    }

    @Override
    public void invoke(Result result, Context context) {
        if (result == null) return;

        String key = "TOTAL_REVENUE";
        
        BigDecimal revenue = result.getRevenue().setScale(4, RoundingMode.HALF_UP);
        aggregatedResults.put(key, revenue);
    }

    @Override
    public void close() throws Exception {
        super.close();
        asyncFileWriter.start();
        
        for (Map.Entry<String, BigDecimal> entry : aggregatedResults.entrySet()) {

            if (entry.getValue().compareTo(BigDecimal.ZERO) <= 0) continue;

     
            String output = String.format("%s, %s", 
                entry.getKey(), 
                entry.getValue().toPlainString());
            asyncFileWriter.enqueue(output);
        }
    }
}
