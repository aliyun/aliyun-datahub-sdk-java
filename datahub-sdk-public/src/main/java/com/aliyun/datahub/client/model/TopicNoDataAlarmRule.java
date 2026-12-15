package com.aliyun.datahub.client.model;

public class TopicNoDataAlarmRule extends AlarmRule {
    private Integer suspendSecond;

    public TopicNoDataAlarmRule() {
        super(AlarmType.USER_TOPIC_NO_DATA);
    }

    public Integer getSuspendSecond() {
        return suspendSecond;
    }

    public void setSuspendSecond(Integer suspendSecond) {
        this.suspendSecond = suspendSecond;
    }
}
