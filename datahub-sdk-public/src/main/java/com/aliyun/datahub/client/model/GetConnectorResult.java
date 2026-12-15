package com.aliyun.datahub.client.model;

import com.aliyun.datahub.client.impl.serializer.GetConnectorResultDeserializer;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;

@JsonDeserialize(using = GetConnectorResultDeserializer.class)
public class GetConnectorResult extends ConnectorEntry {
}
