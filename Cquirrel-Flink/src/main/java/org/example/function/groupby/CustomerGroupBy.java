package org.example.function.groupby;
import org.example.entity.Customer;
import org.apache.flink.api.java.functions.KeySelector;

public class CustomerGroupBy implements KeySelector<Customer, String> {
    @Override
    public String getKey(Customer value) { return value.getKeyValue(); }
}