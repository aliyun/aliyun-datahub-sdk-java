package com.aliyun.datahub.client.model;

import java.util.List;

public class SourceDtsConfig extends SourceConfig {
    /**
     * The endpoint of dts service
     */
    private String endpoint;

    /**
     * The dts topic name
     */
    private String topic;

    /**
     * The subscription ID of dts
     */
    private String subId;

    /**
     * The user of dts subscription
     */
    private String user;

    /**
     * The password of dts subscription
     */
    private String password;

    /**
     * Id fields to assign shard
     */
    private List<String> idFields;

    public String getEndpoint() {
        return endpoint;
    }

    public void setEndpoint(String endpoint) {
        this.endpoint = endpoint;
    }

    public String getTopic() {
        return topic;
    }

    public void setTopic(String topic) {
        this.topic = topic;
    }

    public String getSubId() {
        return subId;
    }

    public void setSubId(String subId) {
        this.subId = subId;
    }

    public String getUser() {
        return user;
    }

    public void setUser(String user) {
        this.user = user;
    }

    public String getPassword() {
        return password;
    }

    public void setPassword(String password) {
        this.password = password;
    }

    public List<String> getIdFields() {
        return idFields;
    }

    public void setIdFields(List<String> idFields) {
        this.idFields = idFields;
    }
}
