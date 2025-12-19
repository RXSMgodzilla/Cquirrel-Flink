package org.example.entity;

import org.example.constant.TpcHConstants;
import org.example.exception.DataFormatException;

public class Customer extends BaseEntity {

    public Customer() {
        super();
    }

    public Customer(String[] rawFields) {
        super(rawFields);
    }

    @Override
    protected void parseRawFields(String[] rawFields) {
        try {
            // rawFields: [table, custkey, name, address, nationkey, phone, acctbal, mktsegment, comment]
            setFieldValue(TpcHConstants.FIELD_C_CUSTKEY, rawFields[1]);
            setFieldValue(TpcHConstants.FIELD_C_MKTSEGMENT, rawFields[7]);
            setKeyValue(getFieldValue(TpcHConstants.FIELD_C_CUSTKEY));
        } catch (Exception e) {
            throw new DataFormatException("Failed to parse Customer data", e);
        }
    }

    public boolean isAutomobileSegment() {
        return TpcHConstants.MKT_SEGMENT_AUTOMOBILE.equals(
                getFieldValue(TpcHConstants.FIELD_C_MKTSEGMENT));
    }
}