package com.aliyun.datahub.client.exception;

public class ExpiredAccessTokenException extends DatahubClientException {
    public ExpiredAccessTokenException(DatahubClientException ex) {
        super(ex);
    }
}
