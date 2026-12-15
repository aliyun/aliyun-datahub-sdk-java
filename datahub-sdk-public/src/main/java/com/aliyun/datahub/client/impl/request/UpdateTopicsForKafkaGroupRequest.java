package com.aliyun.datahub.client.impl.request;

import com.aliyun.datahub.client.model.UpdateKafkaGroupMode;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.List;

public class UpdateTopicsForKafkaGroupRequest extends BaseRequest {

    @JsonProperty("Mode")
    private UpdateKafkaGroupMode mode;

    @JsonProperty("Topics")
    private List<String> topics;

    public UpdateTopicsForKafkaGroupRequest() {
        setAction("updatetopics");
    }

    public UpdateKafkaGroupMode getMode() {
        return mode;
    }

    public UpdateTopicsForKafkaGroupRequest setMode(UpdateKafkaGroupMode mode) {
        this.mode = mode;
        return this;
    }

    public List<String> getTopics() {
        return topics;
    }

    public UpdateTopicsForKafkaGroupRequest setTopics(List<String> topics) {
        this.topics = topics;
        return this;
    }
}
