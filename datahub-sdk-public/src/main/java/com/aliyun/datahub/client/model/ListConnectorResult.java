package com.aliyun.datahub.client.model;

import com.aliyun.datahub.client.impl.serializer.ListConnectorResultDeserializer;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;

import java.util.List;

@JsonDeserialize(using = ListConnectorResultDeserializer.class)
public class ListConnectorResult extends BaseResult {
    @Deprecated
    private List<String> connectorNames;

    private List<String> connectorIds;

    private List<ConnectorEntry> connectorDetails;

    public List<String> getConnectorNames() {
        return connectorNames;
    }

    public void setConnectorNames(List<String> connectorNames) {
        this.connectorNames = connectorNames;
    }

    public List<String> getConnectorIds() {
        return connectorIds;
    }

    public void setConnectorIds(List<String> connectorIds) {
        this.connectorIds = connectorIds;
    }

    public List<ConnectorEntry> getConnectorDetails() {
        return connectorDetails;
    }

    public void setConnectorDetails(List<ConnectorEntry> connectorDetails) {
        this.connectorDetails = connectorDetails;
    }
}
