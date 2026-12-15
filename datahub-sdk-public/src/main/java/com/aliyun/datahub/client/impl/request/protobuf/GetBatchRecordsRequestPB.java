package com.aliyun.datahub.client.impl.request.protobuf;

import static com.aliyun.datahub.client.http.common.Constants.CONTENT_BINARY;

public class GetBatchRecordsRequestPB extends GetRecordsRequestPB {
    @Override
    public String getContentType() {
        return CONTENT_BINARY;
    }
}
