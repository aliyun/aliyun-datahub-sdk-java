package com.aliyun.datahub.client.exception;

public class ShardNotFoundException extends ResourceNotFoundException {
    public ShardNotFoundException(DatahubClientException ex) {
        super(ex);
    }
}
