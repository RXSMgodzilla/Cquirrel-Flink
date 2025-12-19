package org.example.entity;

import org.example.constant.TpcHConstants;
import org.example.exception.DataFormatException;
import java.math.BigDecimal;
import java.time.LocalDate;

public class LineItem extends BaseEntity {
    public LineItem() { super(); }
    public LineItem(String[] rawFields) { super(rawFields); }

    @Override
    protected void parseRawFields(String[] rawFields) {
        try {

            setFieldValue("l_orderkey", rawFields[1]);      // Index 1
            setFieldValue("l_quantity", rawFields[5]);      // Index 5
            setFieldValue("l_extendedprice", rawFields[6]); // Index 6
            setFieldValue("l_discount", rawFields[7]);      // Index 7
            setFieldValue("l_shipdate", rawFields[11]);     // Index 11
        
            setKeyValue(getFieldValue("l_orderkey"));
        } catch (Exception e) {
            throw new DataFormatException("Failed to parse LineItem data", e);
        }
    }

    public boolean isShipDateAfterThreshold() {
        try {
            String shipDate = getFieldValue(TpcHConstants.FIELD_L_SHIPDATE);
            return LocalDate.parse(shipDate).isAfter(
                    LocalDate.parse(TpcHConstants.SHIP_DATE_THRESHOLD));
        } catch (Exception e) { return false; }
    }

    public BigDecimal calculateRevenue() {
        try {
            BigDecimal extendedPrice = new BigDecimal(getFieldValue(TpcHConstants.FIELD_L_EXTENDEDPRICE));
            BigDecimal discount = new BigDecimal(getFieldValue(TpcHConstants.FIELD_L_DISCOUNT));
            return extendedPrice.multiply(BigDecimal.ONE.subtract(discount));
        } catch (Exception e) {
            return BigDecimal.ZERO;
        }
    }
}
