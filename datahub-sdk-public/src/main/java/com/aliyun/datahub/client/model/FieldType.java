package com.aliyun.datahub.client.model;

public enum FieldType {
    /**
     * 8-byte signed integer
     */
    BIGINT,

    /**
     * Double type
     */
    DOUBLE,

    /**
     * Boolean type, for instance: True/False, true/false, 0/1
     */
    BOOLEAN,
    /**
     * Timestamp, Max:253402271999000000 Min:-62135798400000000
     */
    TIMESTAMP,

    /**
     * String type
     */
    STRING,

    /**
     * Json type
     */
    JSON,

    /**
     * Decimal type
     */
    DECIMAL,

    /**
     * 4-byte signed integer
     */
    INTEGER,

    /**
     * Float type
     */
    FLOAT,

    /**
     * 1-byte signed integer
     */
    TINYINT,

    /**
     * 2-byte signed integer
     */
    SMALLINT,

    /**
     * Array type
     */
    ARRAY,

    /**
     * Map type
     */
    MAP,

    /**
     * Struct type
     */
    STRUCT;
}
