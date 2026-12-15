package com.aliyun.datahub.client.impl.request;

import com.fasterxml.jackson.annotation.JsonProperty;

public class CreateKafkaGroupRequest extends BaseRequest {
    @JsonProperty("Comment")
    private String comment;

    public CreateKafkaGroupRequest() {
        setAction("create");
    }

    public String getComment() {
        return comment;
    }

    public CreateKafkaGroupRequest setComment(String comment) {
        this.comment = comment;
        return this;
    }
}
