package com.aliyun.datahub.client.impl.request;

import com.fasterxml.jackson.annotation.JsonProperty;

public class CreateSubscriptionRequest extends BaseRequest {
    @JsonProperty("SubId")
    private String subId;
    @JsonProperty("Comment")
    private String comment;

    public CreateSubscriptionRequest() {
        setAction("create");
    }

    public String getComment() {
        return comment;
    }

    public CreateSubscriptionRequest setComment(String comment) {
        this.comment = comment;
        return this;
    }

    public String getSubId() {
        return subId;
    }
    public CreateSubscriptionRequest setSubId(String subId) {
        this.subId = subId;
        return this;
    }
}
