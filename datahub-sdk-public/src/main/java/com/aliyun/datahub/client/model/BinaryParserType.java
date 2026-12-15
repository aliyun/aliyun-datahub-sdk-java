package com.aliyun.datahub.client.model;

public enum BinaryParserType {
    DELIMITER_PARSER,
    INFORMATICA_JSON_PARSER;

    public static BinaryParserType fromString(String str) {
        for (BinaryParserType e : BinaryParserType.values()) {
            if (e.name().equalsIgnoreCase(str)) {
                return e;
            }
        }
        return null;
    }
}
