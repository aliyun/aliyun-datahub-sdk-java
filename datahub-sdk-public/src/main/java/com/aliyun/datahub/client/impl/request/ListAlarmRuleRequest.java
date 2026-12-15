package com.aliyun.datahub.client.impl.request;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

public class ListAlarmRuleRequest extends BaseRequest {
    @JsonProperty("Uid")
    @JsonInclude(JsonInclude.Include.NON_NULL)
    private String uid;
    @JsonProperty("PageIndex")
    private int pageIndex;
    @JsonProperty("PageSize")
    private int pageSize;

    public ListAlarmRuleRequest() {
        setAction("list");
    }

    public String getUid() {
        return uid;
    }

    public ListAlarmRuleRequest setUid(String uid) {
        this.uid = uid;
        return this;
    }

    public int getPageIndex() {
        return pageIndex;
    }

    public ListAlarmRuleRequest setPageIndex(int pageIndex) {
        this.pageIndex = pageIndex;
        return this;
    }

    public int getPageSize() {
        return pageSize;
    }

    public ListAlarmRuleRequest setPageSize(int pageSize) {
        this.pageSize = pageSize;
        return this;
    }
}
