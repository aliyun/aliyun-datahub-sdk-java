package com.aliyun.datahub.client.model;

public class CollectorSyncDelayAlarmRule extends AlarmRule {
    private String collectorId;
    private Integer delaySecond;

    public CollectorSyncDelayAlarmRule() {
        super(AlarmType.USER_COLLECTOR_SYNC_DELAY);
    }

    public String getCollectorId() {
        return collectorId;
    }

    public void setCollectorId(String collectorId) {
        this.collectorId = collectorId;
    }

    public Integer getDelaySecond() {
        return delaySecond;
    }

    public void setDelaySecond(Integer delaySecond) {
        this.delaySecond = delaySecond;
    }

    @Override
    public String getExtraResource() { return getCollectorId(); }

    @Override
    public String getExtraResourceName() { return "CollectorId"; }
}
