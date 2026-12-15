package com.aliyun.datahub.client.model;

import com.google.protobuf.Message;

public interface BaseProtobufModel {
    // record serialize type
    String getContentType();

    // get message
    Message getMessage();
    // set message
    void setMessage(Message message);
}
