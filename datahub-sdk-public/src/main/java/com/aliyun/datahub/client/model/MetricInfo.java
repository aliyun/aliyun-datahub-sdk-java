package com.aliyun.datahub.client.model;

import com.fasterxml.jackson.annotation.JsonProperty;

public class MetricInfo {
    @JsonProperty("Requests")
    private long requests = 0;
    @JsonProperty("Records")
    private long records = 0;
    @JsonProperty("Bytes")
    private long bytes = 0;
    @JsonProperty("Latency")
    private long latency = 0;
    @JsonProperty("Fails")
    private long fails = 0;

    public MetricInfo() {
    }

    public MetricInfo(long requests, long records, long bytes, long latency, long fails) {
        this.requests = requests;
        this.records = records;
        this.bytes = bytes;
        this.latency = latency;
        this.fails = fails;
    }

    public long getRequests() {
        return requests;
    }

    public void setRequests(long requests) {
        this.requests = requests;
    }

    public long getRecords() {
        return records;
    }

    public void setRecords(long records) {
        this.records = records;
    }

    public long getBytes() {
        return bytes;
    }

    public void setBytes(long bytes) {
        this.bytes = bytes;
    }

    public long getLatency() {
        return latency;
    }

    public void setLatency(long latency) {
        this.latency = latency;
    }

    public long getFails() {
        return fails;
    }

    public void setFails(long fails) {
        this.fails = fails;
    }
}
