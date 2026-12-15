package com.aliyun.datahub.client.impl.request;

import com.fasterxml.jackson.annotation.JsonProperty;

public class DeleteTopicSchemaRequest extends BaseRequest {
    @JsonProperty("VersionId")
    private int versionId;

    public DeleteTopicSchemaRequest() {
        setAction("DeleteSchema");
    }

    public int getVersionId() {
        return versionId;
    }

    public DeleteTopicSchemaRequest setVersionId(int versionId) {
        this.versionId = versionId;
        return this;
    }
}
