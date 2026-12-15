package com.aliyun.datahub.client.impl.request;

import com.fasterxml.jackson.annotation.JsonProperty;

public class UpdateKafkaGroupRequest extends BaseRequest {
    @JsonProperty("Comment")
    private String comment;

    public String getComment() {
        return comment;
    }

    public UpdateKafkaGroupRequest setComment(String comment) {
        this.comment = comment;
        return this;
    }
}
