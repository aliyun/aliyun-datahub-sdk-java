package com.aliyun.datahub.client.model;

public enum MetricType {
    READ_BYTES("ReadBytes"),
    READ_RAW_BYTES("ReadRawBytes"),
    READ_LATENCY("ReadLatency"),
    READ_QPS("ReadQPS"),
    READ_RPS("ReadRPS"),
    READ_FAILS("ReadFails"),
    WRITE_BYTES("WriteBytes"),
    WRITE_RAW_BYTES("WriteRawBytes"),
    WRITE_LATENCY("WriteLatency"),
    WRITE_QPS("WriteQPS"),
    WRITE_RPS("WriteRPS"),
    WRITE_FAILS("WriteFails"),
    INPUT_TOKENS("InputTokens"),
    OUTPUT_TOKENS("OutputTokens"),
    REQUEST_COUNT("RequestCount");

    private String title;
    MetricType(String title) {
        this.title = title;
    }

    public String getTitle() {
        return title;
    }
}
