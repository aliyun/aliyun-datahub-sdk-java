package com.aliyun.datahub.client.exception;

public class OperationDeniedException extends DatahubClientException {
    public OperationDeniedException(String message) {
        super(message);
    }

    public OperationDeniedException(DatahubClientException ex) {
        super(ex);
    }
}
