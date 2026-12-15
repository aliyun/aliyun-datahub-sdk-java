package com.aliyun.datahub.client.impl.serializer;

import com.aliyun.datahub.client.model.ConnectorEntry;
import com.aliyun.datahub.client.model.GetConnectorResult;

public class GetConnectorResultDeserializer extends ConnectorEntryDeserializer {
    @Override
    protected ConnectorEntry createInstance() {
        return new GetConnectorResult();
    }
}
