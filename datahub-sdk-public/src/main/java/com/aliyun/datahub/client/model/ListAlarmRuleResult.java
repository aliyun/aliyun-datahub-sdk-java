package com.aliyun.datahub.client.model;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.List;

public class ListAlarmRuleResult extends BaseResult {
    @JsonProperty("TotalCount")
    private long totalCount;
    @JsonProperty("PageCount")
    private int pageCount;
    @JsonProperty("AlarmRules")
    private List<AlarmRuleEntry> alarmRules;

    public long getTotalCount() {
        return totalCount;
    }

    public void setTotalCount(long totalCount) {
        this.totalCount = totalCount;
    }

    public int getPageCount() {
        return pageCount;
    }

    public void setPageCount(int pageCount) {
        this.pageCount = pageCount;
    }

    public List<AlarmRuleEntry> getAlarmRules() {
        return alarmRules;
    }

    public void setAlarmRules(List<AlarmRuleEntry> alarmRules) {
        this.alarmRules = alarmRules;
    }
}
