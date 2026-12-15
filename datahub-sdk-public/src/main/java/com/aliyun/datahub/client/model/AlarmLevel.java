package com.aliyun.datahub.client.model;

public enum AlarmLevel {
    WARNING,
    ERROR,
    CRITICAL;

    public static AlarmLevel fromString(String str) {
        for (AlarmLevel e : AlarmLevel.values()) {
            if (e.name().equalsIgnoreCase(str)) {
                return e;
            }
        }
        return null;
    }
}
