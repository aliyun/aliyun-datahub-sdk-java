package com.aliyun.datahub.client.model;

public class DelimiterParserConfig extends BinaryParserConfig {
    private String lineDelimiter;
    private String columnDelimiter;
    private String nullValue;

    public DelimiterParserConfig() {
        this.binaryParserType = BinaryParserType.DELIMITER_PARSER;
    }

    public String getLineDelimiter() {
        return lineDelimiter;
    }

    public void setLineDelimiter(String lineDelimiter) {
        this.lineDelimiter = lineDelimiter;
    }

    public String getColumnDelimiter() {
        return columnDelimiter;
    }

    public void setColumnDelimiter(String columnDelimiter) {
        this.columnDelimiter = columnDelimiter;
    }

    public String getNullValue() {
        return nullValue;
    }

    public void setNullValue(String nullValue) {
        this.nullValue = nullValue;
    }
}
