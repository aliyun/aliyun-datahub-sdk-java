package com.aliyun.datahub.client.exception;

public class ResourceOfflineException extends DatahubClientException {
    public ResourceOfflineException(DatahubClientException ex) {
        super(ex);
    }
}
