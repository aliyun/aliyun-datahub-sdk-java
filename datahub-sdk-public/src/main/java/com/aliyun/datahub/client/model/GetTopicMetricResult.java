package com.aliyun.datahub.client.model;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.List;

public class GetTopicMetricResult extends BaseResult {
    @JsonProperty("AggType")
    private AggType aggType;

    @JsonProperty("MetricData")
    private List<MetricRecord> metricData;

    public List<MetricRecord> getMetricData() {
        return metricData;
    }

    public void setMetricData(List<MetricRecord> metricData) {
        this.metricData = metricData;
    }

    public AggType getAggType() {
        return aggType;
    }

    public void setAggType(String aggType) {
        this.aggType = AggType.valueOf(aggType);
    }

    public void setAggType(AggType aggType) {
        this.aggType = aggType;
    }
}
