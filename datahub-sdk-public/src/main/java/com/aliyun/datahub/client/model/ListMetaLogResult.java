package com.aliyun.datahub.client.model;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.List;

public class ListMetaLogResult extends BaseResult {
    @JsonProperty("TotalCount")
    private int totalCount;
    @JsonProperty("MetaLogs")
    private List<MetaLog> metaLogs;

    public int getTotalCount() {
        return totalCount;
    }

    public void setTotalCount(int totalCount) {
        this.totalCount = totalCount;
    }

    public List<MetaLog> getMetaLogs() {
        return metaLogs;
    }

    public void setMetaLogs(List<MetaLog> metaLogs) {
        this.metaLogs = metaLogs;
    }
}
