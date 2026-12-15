package com.aliyun.datahub.client.model;

import java.util.List;
import java.util.Map;

public class SinkPaimonConfig extends SinkConfig {
    public enum PartitionMode {
        SYSTEM_TIME,
        META_TIME,
        USER_DEFINE,
    }

    private String endpoint;
    private String rootPath;
    private String database;
    private String table;

    private AuthMode authMode = AuthMode.STS;
    private String roleName;
    private String accessId;
    private String accessKey;

    /**
     * Partition fields
     * Only for create table, if table exists, is invalid
     */
    private List<String> partitionFields;

    /**
     * Partition config
     * Generate partition fields data by time
     * The timing of use depends on {@link #partitionMode}
     */
    private Map<String, String> partitionConfig;

    /**
     * Partition mode
     * USER_DEFINE means partition by values from user-defined columns
     * SYSTEM_TIME means partition by time of writing data
     * META_TIME means partition by the time obtained from the attribute, with the key being __dh_meta_time__, Unit: Minute
     */
    private PartitionMode partitionMode = PartitionMode.SYSTEM_TIME;

    /**
     * The duration for which data in a Paimon partition is stored.
     * Unit: Minute
     */
    private int timeRange = 60;

    /**
     * Time interval between two commits.
     * Unit: Seconds
     */
    private int commitInterval = 300;

    /**
     * Timezone for table, used for compute partition
     * If not set, use default(Asia/Shanghai)
     */
    private String timeZone;

    /**
     * Other Paimon customized configurations
     */
    private Map<String, String> options;

    public String getEndpoint() {
        return endpoint;
    }

    public void setEndpoint(String endpoint) {
        this.endpoint = endpoint;
    }

    public String getRootPath() {
        return rootPath;
    }

    public void setRootPath(String rootPath) {
        this.rootPath = rootPath;
    }

    public String getDatabase() {
        return database;
    }

    public void setDatabase(String database) {
        this.database = database;
    }

    public String getTable() {
        return table;
    }

    public void setTable(String table) {
        this.table = table;
    }

    public AuthMode getAuthMode() {
        return authMode;
    }

    public void setAuthMode(AuthMode authMode) {
        this.authMode = authMode;
    }

    public String getRoleName() {
        return roleName;
    }

    public void setRoleName(String roleName) {
        this.roleName = roleName;
    }

    public String getAccessId() {
        return accessId;
    }

    public void setAccessId(String accessId) {
        this.accessId = accessId;
    }

    public String getAccessKey() {
        return accessKey;
    }

    public void setAccessKey(String accessKey) {
        this.accessKey = accessKey;
    }

    public List<String> getPartitionFields() {
        return partitionFields;
    }

    public void setPartitionFields(List<String> partitionFields) {
        this.partitionFields = partitionFields;
    }

    public Map<String, String> getPartitionConfig() {
        return partitionConfig;
    }

    public void setPartitionConfig(Map<String, String> partitionConfig) {
        this.partitionConfig = partitionConfig;
    }

    public PartitionMode getPartitionMode() {
        return partitionMode;
    }

    public void setPartitionMode(PartitionMode partitionMode) {
        this.partitionMode = partitionMode;
    }

    public int getTimeRange() {
        return timeRange;
    }

    public void setTimeRange(int timeRange) {
        this.timeRange = timeRange;
    }

    public int getCommitInterval() {
        return commitInterval;
    }

    public void setCommitInterval(int commitInterval) {
        this.commitInterval = commitInterval;
    }

    public String getTimeZone() {
        return timeZone;
    }

    public void setTimeZone(String timeZone) {
        this.timeZone = timeZone;
    }

    public Map<String, String> getOptions() {
        return options;
    }

    public void setOptions(Map<String, String> options) {
        this.options = options;
    }
}
