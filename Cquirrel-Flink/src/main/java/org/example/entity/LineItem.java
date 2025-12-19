package org.example.entity;

import org.example.constant.TpcHConstants;
import org.example.exception.DataFormatException;
import java.math.BigDecimal;
import java.time.LocalDate;

public class LineItem extends BaseEntity {

    public LineItem() {
        super();
    }

    public LineItem(String[] rawFields) {
        super(rawFields);
    }

    @Override
    protected void parseRawFields(String[] rawFields) {
        try {
            // rawFields: [table, orderkey, partkey, suppkey, linenumber, ..., extendedprice, discount, ..., shipdate, ...]
            setFieldValue(TpcHConstants.FIELD_L_ORDERKEY, rawFields[1]);
            setFieldValue(TpcHConstants.FIELD_L_EXTENDEDPRICE, rawFields[6]);
            setFieldValue(TpcHConstants.FIELD_L_DISCOUNT, rawFields[7]);
            setFieldValue(TpcHConstants.FIELD_L_SHIPDATE, rawFields[11]);
            
            // 默认 Key 为 OrderKey
            setKeyValue(getFieldValue(TpcHConstants.FIELD_L_ORDERKEY));
        } catch (Exception e) {
            throw new DataFormatException("Failed to parse LineItem data", e);
        }
    }

    public boolean isShipDateAfterThreshold() {
        try {
            String shipDate = getFieldValue(TpcHConstants.FIELD_L_SHIPDATE);
            return LocalDate.parse(shipDate).isAfter(
                    LocalDate.parse(TpcHConstants.SHIP_DATE_THRESHOLD));
        } catch (Exception e) {
            throw new DataFormatException("Failed to parse ship date", e);
        }
    }

    public BigDecimal calculateRevenue() {
        try {
            BigDecimal extendedPrice = new BigDecimal(getFieldValue(TpcHConstants.FIELD_L_EXTENDEDPRICE));
            BigDecimal discount = new BigDecimal(getFieldValue(TpcHConstants.FIELD_L_DISCOUNT));
            return extendedPrice.multiply(BigDecimal.ONE.subtract(discount));
        } catch (Exception e) {
            throw new DataFormatException("Failed to calculate revenue", e);
        }
    }
}