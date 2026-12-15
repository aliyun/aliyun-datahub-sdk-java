package com.aliyun.datahub.client.model;

public class ConnectorDoneDelayAlarmRule extends AlarmRule {
    private String connectorId;
    private Integer delaySecond;

    public ConnectorDoneDelayAlarmRule() {
        super(AlarmType.USER_CONNECTOR_DONE_DELAY);
    }

    public String getConnectorId() {
        return connectorId;
    }

    public void setConnectorId(String connectorId) {
        this.connectorId = connectorId;
    }

    public Integer getDelaySecond() {
        return delaySecond;
    }

    public void setDelaySecond(Integer delaySecond) {
        this.delaySecond = delaySecond;
    }

    @Override
    public String getExtraResource() { return getConnectorId(); }

    @Override
    public String getExtraResourceName() { return "ConnectorId"; }
}
