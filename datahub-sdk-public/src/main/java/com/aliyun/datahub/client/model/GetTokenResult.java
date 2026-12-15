package com.aliyun.datahub.client.model;

import com.fasterxml.jackson.annotation.JsonProperty;

public class GetTokenResult extends BaseResult {
    @JsonProperty("Token")
    private String token;

    @JsonProperty("Duration")
    private long duration;

    public String getToken() { return token; }

    public void setToken(String token) { this.token = token; }

    public long getDuration() {
        return duration;
    }

    public void setDuration(long duration) {
        this.duration = duration;
    }
}
