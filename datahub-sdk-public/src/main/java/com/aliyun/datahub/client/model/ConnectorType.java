package com.aliyun.datahub.client.model;

public enum ConnectorType {
    SINK_ODPS,
    SINK_DATAHUB,
    SINK_OSS,
    SINK_ES,
    SINK_ADS,
    SINK_MYSQL,
    SINK_FC,
    SINK_OTS,
    SINK_HOLOGRES,
    SINK_PAIMON,

    SOURCE_DTS;

    public static ConnectorType fromString(String str) {
        for (ConnectorType e : ConnectorType.values()) {
            if (e.name().equalsIgnoreCase(str)) {
                return e;
            }
        }
        return null;
    }
}
