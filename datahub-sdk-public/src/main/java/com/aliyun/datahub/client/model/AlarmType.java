package com.aliyun.datahub.client.model;

public enum AlarmType {
    USER_TOPIC_NO_DATA,
    USER_SUB_READ_DELAY,
    USER_CONNECTOR_DONE_DELAY,
    USER_COLLECTOR_SYNC_DELAY,
    USER_COLLECTOR_NODE_FAULT;

    public static AlarmType fromString(String str) {
        for (AlarmType e : AlarmType.values()) {
            if (e.name().equalsIgnoreCase(str)) {
                return e;
            }
        }
        return null;
    }
}
