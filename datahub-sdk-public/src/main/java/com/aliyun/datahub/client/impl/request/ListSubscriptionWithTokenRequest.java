package com.aliyun.datahub.client.impl.request;

import com.fasterxml.jackson.annotation.JsonProperty;

public class ListSubscriptionWithTokenRequest extends BaseRequest {
    @JsonProperty("Token")
    private String token;

    @JsonProperty("PageSize")
    private int pageSize;

    public ListSubscriptionWithTokenRequest() {
        setAction("listwithtoken");
    }

    public String getToken() {
        return token;
    }

    public ListSubscriptionWithTokenRequest setToken(String token) {
        this.token = token;
        return this;
    }

    public int getPageSize() {
        return pageSize;
    }

    public ListSubscriptionWithTokenRequest setPageSize(int pageSize) {
        this.pageSize = pageSize;
        return this;
    }
}
