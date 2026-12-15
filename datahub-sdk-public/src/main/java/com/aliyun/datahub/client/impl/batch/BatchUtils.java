package com.aliyun.datahub.client.impl.batch;

import com.aliyun.datahub.client.model.RecordSchema;

public class BatchUtils {
    public static byte getByteValue(Object obj) {
        if (obj instanceof Byte) {
            return (Byte) obj;
        } else if (obj instanceof Short) {
            return ((Short) obj).byteValue();
        } else if (obj instanceof Integer) {
            return ((Integer) obj).byteValue();
        } else {
            return ((Long) obj).byteValue();
        }
    }

    public static short getShortValue(Object obj) {
        if (obj instanceof Byte) {
            return ((Byte) obj).shortValue();
        } else if (obj instanceof Short) {
            return (Short) obj;
        } else if (obj instanceof Integer) {
            return ((Integer) obj).shortValue();
        } else {
            return ((Long) obj).shortValue();
        }
    }

    public static int getIntValue(Object obj) {
        if (obj instanceof Byte) {
            return ((Byte) obj).intValue();
        } else if (obj instanceof Short) {
            return ((Short) obj).intValue();
        } else if (obj instanceof Integer) {
            return (Integer) obj;
        } else {
            return ((Long) obj).intValue();
        }
    }

    public static long getLongValue(Object obj) {
        if (obj instanceof Byte) {
            return ((Byte) obj).longValue();
        } else if (obj instanceof Short) {
            return ((Short) obj).longValue();
        } else if (obj instanceof Integer) {
            return ((Integer) obj).longValue();
        } else {
            return (Long) obj;
        }
    }

    public static float getFloatValue(Object obj) {
        if (obj instanceof Float) {
            return (Float) obj;
        } else {
            return ((Double) obj).floatValue();
        }
    }

    public static double getDoubleValue(Object obj) {
        if (obj instanceof Float) {
            return ((Float) obj).doubleValue();
        } else {
            return (Double) obj;
        }
    }

    public static RecordSchema truncateRecordSchema(RecordSchema schema, int columnNum) {
        if (schema == null || columnNum == 0 || columnNum == schema.getFields().size()) {
            return schema;
        }

        RecordSchema newSchema = new RecordSchema();
        for (int i = 0; i < columnNum; ++i) {
            newSchema.addField(schema.getField(i));
        }
        return newSchema;
    }
}
