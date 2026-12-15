package com.aliyun.datahub.client.model;

import com.fasterxml.jackson.annotation.JsonProperty;

public class GetKafkaGroupResult extends BaseResult {
    private String projectName;
    private String groupName;

    @JsonProperty("Creator")
    private String creator;

    @JsonProperty("CreateTime")
    private long createTime;

    @JsonProperty("LastModifyTime")
    private long lastModifyTime;

    @JsonProperty("Comment")
    private String comment;

    public String getProjectName() {
        return projectName;
    }

    public GetKafkaGroupResult setProjectName(String projectName) {
        this.projectName = projectName;
        return this;
    }

    public String getGroupName() {
        return groupName;
    }

    public GetKafkaGroupResult setGroupName(String groupName) {
        this.groupName = groupName;
        return this;
    }

    public String getCreator() {
        return creator;
    }

    public GetKafkaGroupResult setCreator(String creator) {
        this.creator = creator;
        return this;
    }

    public long getCreateTime() {
        return createTime;
    }

    public GetKafkaGroupResult setCreateTime(long createTime) {
        this.createTime = createTime;
        return this;
    }

    public long getLastModifyTime() {
        return lastModifyTime;
    }

    public GetKafkaGroupResult setLastModifyTime(long lastModifyTime) {
        this.lastModifyTime = lastModifyTime;
        return this;
    }

    public String getComment() {
        return comment;
    }

    public GetKafkaGroupResult setComment(String comment) {
        this.comment = comment;
        return this;
    }
}
