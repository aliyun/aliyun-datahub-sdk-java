package com.aliyun.datahub.client.impl.request;

import com.fasterxml.jackson.annotation.JsonProperty;

public class UpdateProjectVpcWhiteListRequest {
    @JsonProperty("VpcIds")
    private String vpcIds;


    public String getVpcIds() {
        return vpcIds;
    }

    public UpdateProjectVpcWhiteListRequest setVpcIds(String vpcIds) {
        this.vpcIds = vpcIds;
        return  this;
    }
}
