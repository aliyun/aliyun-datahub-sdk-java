package com.aliyun.datahub.client.exception;

public class ResourceNotFoundException extends DatahubClientException {
    public ResourceNotFoundException(String errMsg) {
        super(errMsg);
    }
    public ResourceNotFoundException(DatahubClientException ex) {
        super(ex);
    }
}
