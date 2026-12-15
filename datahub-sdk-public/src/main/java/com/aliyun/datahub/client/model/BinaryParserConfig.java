package com.aliyun.datahub.client.model;

import com.aliyun.datahub.client.impl.serializer.BinaryParserConfigSerializer;
import com.fasterxml.jackson.databind.annotation.JsonSerialize;

import java.util.List;

@JsonSerialize(using = BinaryParserConfigSerializer.class)
public abstract class BinaryParserConfig {
    protected BinaryParserType binaryParserType;
    protected List<String> columnNames;
    protected boolean parseData = true;

    public BinaryParserType getBinaryParserType() {
        return binaryParserType;
    }

    public void setBinaryParserType(BinaryParserType binaryParserType) {
        this.binaryParserType = binaryParserType;
    }

    public List<String> getColumnNames() {
        return columnNames;
    }

    public void setColumnNames(List<String> columnNames) {
        this.columnNames = columnNames;
    }

    public boolean isParseData() {
        return parseData;
    }

    public void setParseData(boolean parseData) {
        this.parseData = parseData;
    }
}
