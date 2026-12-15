package com.aliyun.datahub.client.exception;

public class RequestEntityTooLargeException extends InvalidParameterException {
    public RequestEntityTooLargeException(DatahubClientException ex) {
        super(ex);
    }
}
