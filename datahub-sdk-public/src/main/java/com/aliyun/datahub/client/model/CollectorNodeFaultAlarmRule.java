package com.aliyun.datahub.client.model;

public class CollectorNodeFaultAlarmRule extends AlarmRule {
    private String collectorId;
    private Integer alarmValue;
    private String alarmUnit;

    public CollectorNodeFaultAlarmRule() {
        super(AlarmType.USER_COLLECTOR_NODE_FAULT);
    }

    public String getCollectorId() {
        return collectorId;
    }

    public void setCollectorId(String collectorId) {
        this.collectorId = collectorId;
    }

    public Integer getAlarmValue() {
        return alarmValue;
    }

    public void setAlarmValue(Integer alarmValue) {
        this.alarmValue = alarmValue;
    }

    public String getAlarmUnit() {
        return alarmUnit;
    }

    public void setAlarmUnit(String alarmUnit) {
        this.alarmUnit = alarmUnit;
    }

    @Override
    public String getExtraResource() { return getCollectorId(); }

    @Override
    public String getExtraResourceName() { return "CollectorId"; }
}
