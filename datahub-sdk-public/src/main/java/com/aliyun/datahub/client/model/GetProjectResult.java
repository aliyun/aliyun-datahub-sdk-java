package com.aliyun.datahub.client.model;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.List;

public class GetProjectResult extends BaseResult {
    private String projectName;

    @JsonProperty("CreateTime")
    private long createTime;

    @JsonProperty("Creator")
    private String creator;

    @JsonProperty("LastModifyTime")
    private long lastModifyTime;

    @JsonProperty("Comment")
    private String comment;

    @JsonProperty("VpcWhitelist")
    private List<String> vpcWhitelist;

    @JsonProperty("Status")
    private String status;

    @JsonProperty("IoStatus")
    private String ioStatus;

    public String getProjectName() {
        return projectName;
    }

    public void setProjectName(String projectName) {
        this.projectName = projectName;
    }

    public String getCreator() {
        return creator;
    }

    public void setCreator(String creator) {
        this.creator = creator;
    }

    public long getCreateTime() {
        return createTime;
    }

    public void setCreateTime(long createTime) {
        this.createTime = createTime;
    }

    public long getLastModifyTime() {
        return lastModifyTime;
    }

    public void setLastModifyTime(long lastModifyTime) {
        this.lastModifyTime = lastModifyTime;
    }

    public String getComment() {
        return comment;
    }

    public void setComment(String comment) {
        this.comment = comment;
    }

    public List<String> getVpcWhitelist() {
        return vpcWhitelist;
    }

    public void setVpcWhitelist(List<String> vpcWhitelist) {
        this.vpcWhitelist = vpcWhitelist;
    }

    public String getStatus() {
        return status;
    }

    public void setStatus(String status) {
        this.status = status;
    }

    public String getIoStatus() {
        return ioStatus;
    }

    public void setIoStatus(String ioStatus) {
        this.ioStatus = ioStatus;
    }
}
