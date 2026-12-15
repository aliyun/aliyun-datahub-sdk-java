package com.aliyun.datahub.client.util;

import com.aliyun.datahub.client.exception.InvalidParameterException;
import com.aliyun.datahub.client.model.ArrayTypeInfo;
import com.aliyun.datahub.client.model.MapTypeInfo;
import com.aliyun.datahub.client.model.StructData;
import com.aliyun.datahub.client.model.StructTypeInfo;
import com.aliyun.datahub.client.model.TypeInfo;
import com.aliyun.datahub.client.model.TypeInfoFactory;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.commons.lang3.StringUtils;

import java.math.BigDecimal;
import java.text.DateFormat;
import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public abstract class FormatUtils {
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    // date format
    public static Date parseDateNoTime(String sDate) throws ParseException {
        DateFormat dateFormat = new SimpleDateFormat("yyyyMMdd");
        if (sDate != null && sDate.length() >= "yyyyMMdd".length()) {
            if (!StringUtils.isNumeric(sDate)) {
                throw new ParseException("not all digit", 0);
            } else {
                return dateFormat.parse(sDate);
            }
        } else {
            throw new ParseException("length too little", 0);
        }
    }

    public static Date parseDateNoTime(String sDate, String format) throws ParseException {
        if (StringUtils.isBlank(format)) {
            throw new ParseException("null format.", 0);
        } else {
            DateFormat dateFormat = new SimpleDateFormat(format);
            if (sDate != null && sDate.length() >= format.length()) {
                return dateFormat.parse(sDate);
            } else {
                throw new ParseException("length too little.", 0);
            }
        }
    }


    // check parameter format
    public static void checkProjectName(String projectName, boolean strongValidation) {
        if (!isNameValid(projectName, 3, 32, strongValidation)) {
            throw new InvalidParameterException("ProjectName format is invalid");
        }
    }

    public static void checkProjectName(String projectName) {
        checkProjectName(projectName, false);
    }

    public static void checkTopicName(String topicName, boolean strongValidation) {
        if (!isNameValid(topicName, 1, 128, strongValidation)) {
            throw new InvalidParameterException("TopicName format is invalid");
        }
    }

    public static void checkTopicName(String topicName) {
        checkTopicName(topicName, false);
    }

    public static void checkSubId(String subId) {
        if (!isNameValid(subId, 4, 40, false)) {
            throw new InvalidParameterException("SubId format is invalid");
        }
    }

    public static void checkKafkaGroupName(String groupName) {
        if (!isNameValid(groupName, 3, 128, true)) {
            throw new InvalidParameterException("GroupName format is invalid");
        }
    }

    public static void checkShardId(String shardId) {
        if (!StringUtils.isNumeric(shardId)) {
            throw new InvalidParameterException("ShardId format is invalid");
        }
    }

    public static void checkComment(String comment) {
        if (comment == null || /* (comment.length() < 1 ||*/ comment.length() > 1024) {
            throw new InvalidParameterException("Comment format is invalid");
        }
    }

    public static void checkDay(String day) {
        if (day == null || day.isEmpty() || day.length() != 8) {
            throw new InvalidParameterException("Day format is invalid");
        }
    }

    private static boolean isNameValid(String name, int minLen, int maxLen, boolean strongValidation) {
        if (name == null || (name.length() < minLen || name.length() > maxLen)) {
            return false;
        }

        for (int i = 0; i < name.length(); ++i) {
            char c = name.charAt(i);
            if (i == 0) {
                if (!Character.isAlphabetic(c) && strongValidation) {
                    return false;
                }
            } else {
                if (!Character.isAlphabetic(c) && !Character.isDigit(c) && c != '_') {
                    return false;
                }
            }
        }

        return true;
    }

    // check field value
    private static final long MIN_TIMESTAMP = -62135798400000000L; // 0000-00-00 00:00:00
    private static final long MAX_TIMESTAMP = 253402271999000000L; // 9999-12-31 23:59:59

    public static boolean checkValue(TypeInfo typeInfo, Object value) {
        if (value == null) {
            throw new InvalidParameterException("value is null");
        }

        switch (typeInfo.getType()) {
            case STRING:
                return checkString(value);
            case JSON:
                return checkJson(value);
            case BIGINT:
                return checkBigint(value);
            case DOUBLE:
                return checkDouble(value);
            case BOOLEAN:
                return checkBoolean(value);
            case TIMESTAMP:
                return checkTimestamp(value);
            case DECIMAL:
                return checkDecimal(value);
            case INTEGER:
                return checkInteger(value);
            case FLOAT:
                return checkFloat(value);
            case TINYINT:
                return checkTinyInt(value);
            case SMALLINT:
                return checkSmallInt(value);
            case ARRAY:
                return checkArray(typeInfo, value);
            case MAP:
                return checkMap(typeInfo, value);
            case STRUCT:
                return checkStruct(typeInfo, value);
            default:
                return false;
        }
    }

    private static boolean checkString(Object value) {
        return (value instanceof String);
    }

    private static boolean checkTinyInt(Object value) {
        return (value instanceof Byte) ||
                       (value instanceof Integer && (Integer) value <= Byte.MAX_VALUE && (Integer) value >= Byte.MIN_VALUE) ||
                       (value instanceof Long && (Long) value <= Byte.MAX_VALUE && (Long) value >= Byte.MIN_VALUE);
    }

    private static boolean checkSmallInt(Object value) {
        return (value instanceof Short) ||
                       (value instanceof Integer && (Integer) value <= Short.MAX_VALUE && (Integer) value >= Short.MIN_VALUE) ||
                       (value instanceof Long && (Long) value <= Short.MAX_VALUE && (Long) value >= Short.MIN_VALUE);
    }

    private static boolean checkInteger(Object value) {
        return (value instanceof Integer) ||
                       (value instanceof Long && (Long) value <= Integer.MAX_VALUE && (Long) value >= Integer.MIN_VALUE);
    }

    private static boolean checkBigint(Object value) {
        return ((value instanceof Long) || (value instanceof Integer));
    }

    private static boolean checkFloat(Object value) {
        return (value instanceof Float) || (value instanceof Double);
    }

    private static boolean checkDouble(Object value) {
        return (value instanceof Double);
    }

    private static boolean checkBoolean(Object value) {
        return (value instanceof Boolean);
    }

    private static boolean checkTimestamp(Object value) {
        boolean valid = checkBigint(value);
        if (valid) {
            // add timestamp range check
            long ts = (Long) value;
            if (ts < MIN_TIMESTAMP || ts > MAX_TIMESTAMP) {
                throw new InvalidParameterException("Timestamp range error. min:" + MIN_TIMESTAMP + ", max:" + MAX_TIMESTAMP);
            }
        }
        return valid;
    }

    private static boolean checkDecimal(Object value) {
        return (value instanceof BigDecimal);
    }

    private static boolean checkJson(Object value) {
        if (!(value instanceof String)) {
            return false;
        }

        try {
            String str = (String) value;
            if (str.isEmpty()) {
                return false;
            }

            OBJECT_MAPPER.readTree(str);
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    private static boolean checkArray(TypeInfo typeInfo, Object value) {
        if (!(value instanceof List)) {
            return false;
        }

        List array = (List) value;
        if (array.isEmpty()) {
            return true;
        }

        ArrayTypeInfo arrayTypeInfo = (ArrayTypeInfo) typeInfo;
        for (Object val : array) {
            if (!checkValue(arrayTypeInfo.getElementType(), val)) {
                return false;
            }
        }

        return true;
    }

    private static boolean checkMap(TypeInfo typeInfo, Object value) {
        if (!(value instanceof Map)) {
            return false;
        }

        Map<Object, Object> map = (Map<Object, Object>) value;
        if (map.isEmpty()) {
            return true;
        }

        MapTypeInfo mapTypeInfo = (MapTypeInfo) typeInfo;
        for (Map.Entry<Object, Object> entry : map.entrySet()) {
            if (!checkValue(mapTypeInfo.getKeyType(), entry.getKey())) {
                return false;
            }

            if (!checkValue(mapTypeInfo.getValueType(), entry.getValue())) {
                return false;
            }
        }

        return true;
    }

    private static boolean checkStruct(TypeInfo typeInfo, Object value) {
        if (!(value instanceof StructData)) {
            return false;
        }

        StructData data = (StructData) value;
        StructTypeInfo structTypeInfo = (StructTypeInfo) typeInfo;
        if (!Objects.equals(structTypeInfo, data.getTypeInfo())) {
            return false;
        }

        for (int i = 0; i < data.getTypeInfo().getFieldTypes().size(); ++i) {
            if (data.getValue(i) != null) {
                if (!checkValue(data.getTypeInfo().getFieldTypes().get(i), data.getValue(i))) {
                    return false;
                }
            }
        }

        return true;
    }
}
