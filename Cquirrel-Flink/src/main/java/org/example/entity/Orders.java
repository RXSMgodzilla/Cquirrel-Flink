package org.example.entity;

import org.example.constant.TpcHConstants;
import org.example.exception.DataFormatException;
import java.time.LocalDate;

public class Orders extends BaseEntity {

    public Orders() {
        super();
    }

    public Orders(String[] rawFields) {
        super(rawFields);
    }

    @Override
    protected void parseRawFields(String[] rawFields) {
        try {
            // rawFields: [table, orderkey, custkey, orderstatus, totalprice, orderdate, ...]
            setFieldValue(TpcHConstants.FIELD_O_ORDERKEY, rawFields[1]);
            setFieldValue(TpcHConstants.FIELD_O_CUSTKEY, rawFields[2]);
            setFieldValue(TpcHConstants.FIELD_O_ORDERDATE, rawFields[5]);
            setFieldValue(TpcHConstants.FIELD_O_SHIPPRIORITY, rawFields[8]);
            
            // 使用 custkey 作为 Join 的 Key
            setKeyValue(getFieldValue(TpcHConstants.FIELD_O_CUSTKEY));
        } catch (Exception e) {
            throw new DataFormatException("Failed to parse Orders data", e);
        }
    }

    public boolean isOrderDateBeforeThreshold() {
        try {
            String orderDate = getFieldValue(TpcHConstants.FIELD_O_ORDERDATE);
            return LocalDate.parse(orderDate).isBefore(
                    LocalDate.parse(TpcHConstants.ORDER_DATE_THRESHOLD));
        } catch (Exception e) {
            throw new DataFormatException("Failed to parse order date", e);
        }
    }
}