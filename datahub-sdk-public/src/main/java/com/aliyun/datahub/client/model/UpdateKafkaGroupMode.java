package com.aliyun.datahub.client.model;

public enum UpdateKafkaGroupMode {
    /**
     * add topics for the given kafka group
     */
    ADD,

    /**
     * remove topics for the given kafka group
     */
    REMOVE;
}
