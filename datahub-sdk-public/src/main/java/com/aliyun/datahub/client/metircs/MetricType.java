package com.aliyun.datahub.client.metircs;

public enum MetricType {
    GET_RECORD_QPS("ReadQps"),
    GET_RECORD_RPS("ReadRps"),
    GET_RECORD_THROUGHPUT("ReadThroughput"),
    GET_RECORD_LATENCY("ReadLatency"),

    PUT_RECORD_QPS("WriteQps"),
    PUT_RECORD_RPS("WriteRps"),
    PUT_RECORD_THROUGHPUT("WriteThroughput"),
    PUT_RECORD_LATENCY("WriteLatency");

    private final String name;

    MetricType(String name) {
        this.name = name;
    }

    public String getName() {
        return name;
    }
}
