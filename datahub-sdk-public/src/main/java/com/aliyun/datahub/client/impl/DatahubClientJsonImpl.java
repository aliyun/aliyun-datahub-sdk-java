package com.aliyun.datahub.client.impl;

import com.aliyun.datahub.client.auth.Account;
import com.aliyun.datahub.client.common.DatahubConfig;
import com.aliyun.datahub.client.common.DatahubConstant;
import com.aliyun.datahub.client.exception.DatahubClientException;
import com.aliyun.datahub.client.exception.InvalidParameterException;
import com.aliyun.datahub.client.exception.OperationDeniedException;
import com.aliyun.datahub.client.http.HttpConfig;
import com.aliyun.datahub.client.impl.request.*;
import com.aliyun.datahub.client.impl.schemaregistry.SchemaRegistryFactory;
import com.aliyun.datahub.client.model.*;
import com.aliyun.datahub.client.util.ClientUtils;
import com.aliyun.datahub.client.util.FormatUtils;
import com.aliyun.datahub.client.util.KeyRangeUtils;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public abstract class DatahubClientJsonImpl extends AbstractDatahubClient {
    DatahubClientJsonImpl(String endpoint, Account account, DatahubConfig datahubConfig, HttpConfig httpConfig,
                                 String userAgent, SchemaRegistryFactory schemaRegistryFactory) {
        super(endpoint, account, datahubConfig, httpConfig, userAgent, schemaRegistryFactory);
    }

    @Override
    public GetProjectResult getProject(final String projectName) {
        FormatUtils.checkProjectName(projectName);
        GetProjectResult result = callWrapper(getService().getProject(projectName));
        if (result != null) {
            result.setProjectName(projectName.toLowerCase());
        }
        return result;
    }

    @Override
    public ListProjectResult listProject() {
        return listProject(null);
    }

    @Override
    public ListProjectResult listProject(String filter) {
        return callWrapper(getService().listProject(filter));
    }

    @Override
    public CreateProjectResult createProject(String projectName, String comment) {
        FormatUtils.checkProjectName(projectName, true);
        FormatUtils.checkComment(comment);

        final CreateProjectRequest request = new CreateProjectRequest().setComment(comment);
        return callWrapper(getService().createProject(projectName, request));
    }

    @Override
    public UpdateProjectResult updateProject(String projectName, String comment) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkComment(comment);

        final UpdateProjectRequest request = new UpdateProjectRequest().setComment(comment);
        return callWrapper(getService().updateProject(projectName, request));
    }

    @Override
    public UpdateProjectVpcWhitelistResult updateProjectVpcWhitelist(String projectName, String vpcIds) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkComment(vpcIds);

        final UpdateProjectVpcWhiteListRequest request = new UpdateProjectVpcWhiteListRequest().setVpcIds(vpcIds);
        return callWrapper(getService().updateProject(projectName, request));
    }

    @Override
    public DeleteProjectResult deleteProject(String projectName) {
        FormatUtils.checkProjectName(projectName);
        return callWrapper(getService().deleteProject(projectName));
    }

    @Override
    public void waitForShardReady(String projectName, String topicName) {
        waitForShardReady(projectName, topicName, MAX_WAITING_TIME_IN_MS);
    }

    @Override
    public void waitForShardReady(String projectName, String topicName, long timeout) {
        if (timeout < 0) {
            throw new InvalidParameterException("Invalid timeout value: " + timeout);
        }

        timeout = Math.min(timeout, MAX_WAITING_TIME_IN_MS);
        long start = System.currentTimeMillis();
        long end = start + timeout;
        boolean allShardReady = false;
        while (start < end) {
            allShardReady = isAllShardReady(projectName, topicName);
            if (allShardReady) {
                break;
            }

            ClientUtils.silentSleep(1000L);
            start = System.currentTimeMillis();
        }

        if (!allShardReady) {
            throw new DatahubClientException("Wait loading shards timeout");
        }
    }

    private boolean isAllShardReady(String projectName, String topicName) {
        ListShardResult result = listShard(projectName, topicName);
        for (ShardEntry entry : result.getShards()) {
            if (ShardState.ACTIVE != entry.getState() && ShardState.CLOSED != entry.getState()) {
                return false;
            }
        }
        return true;
    }


    @Override
    public CreateTopicResult createTopic(String projectName, String topicName, int shardCount, int lifeCycle, RecordType recordType, String comment) {
        return createTopic(projectName, topicName, shardCount, lifeCycle, recordType, null, comment, ExpandMode.SPLIT_EXTEND);
    }

    @Override
    public CreateTopicResult createTopic(String projectName, String topicName, int shardCount, int lifeCycle, RecordType recordType, String comment, ExpandMode expandMode) {
        return createTopic(projectName, topicName, shardCount, lifeCycle, recordType, null, comment, expandMode);
    }

    @Override
    public CreateTopicResult createTopic(String projectName, String topicName, int shardCount, int lifeCycle, RecordType recordType, RecordSchema recordSchema, String comment) {
        return createTopic(projectName, topicName, shardCount, lifeCycle, recordType, recordSchema, comment, ExpandMode.SPLIT_EXTEND);
    }

    @Override
    public CreateTopicResult createTopic(String projectName, String topicName, int shardCount, int lifeCycle, RecordType recordType, RecordSchema recordSchema, String comment, ExpandMode expandMode) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName, true);
        FormatUtils.checkComment(comment);
        if (shardCount <= 0) {
            throw new InvalidParameterException("ShardCount is invalid");
        }

        if (lifeCycle <= 0) {
            throw new InvalidParameterException("LifeCycle is invalid");
        }

        if ((recordType == RecordType.TUPLE && recordSchema == null) ||
                (recordType == RecordType.BLOB && recordSchema != null)) {
            throw new InvalidParameterException("Record type is invalid");
        }

        final CreateTopicRequest request = new CreateTopicRequest()
                .setShardCount(shardCount)
                .setLifeCycle(lifeCycle)
                .setRecordType(recordType)
                .setRecordSchema(recordSchema)
                .setComment(comment)
                .setExpandMode(expandMode);

        return callWrapper(getService().createTopic(projectName, topicName, request));
    }

    @Override
    public CreateTopicResult createTopic(String projectName, String topicName, TopicOption topicOption) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName, true);
        FormatUtils.checkComment(topicOption.getComment());

        if (topicOption.getShardCount() <= 0) {
            throw new InvalidParameterException("ShardCount is invalid");
        }

        if (topicOption.getLifeCycle() <= 0) {
            throw new InvalidParameterException("LifeCycle is invalid");
        }

        if ((topicOption.getRecordType() == RecordType.TUPLE && topicOption.getRecordSchema() == null) ||
                (topicOption.getRecordType() == RecordType.BLOB && topicOption.getRecordSchema() != null)) {
            throw new InvalidParameterException("Record type is invalid");
        }

        final CreateTopicRequest request = new CreateTopicRequest()
                                                   .setShardCount(topicOption.getShardCount())
                                                   .setLifeCycle(topicOption.getLifeCycle())
                                                   .setRecordType(topicOption.getRecordType())
                                                   .setRecordSchema(topicOption.getRecordSchema())
                                                   .setComment(topicOption.getComment())
                                                   .setExpandMode(topicOption.getExpandMode())
                                                   .setEnableSchemaRegistry(topicOption.getEnableSchemaRegistry())
                                                   .setCompressType(topicOption.getCompressType());

        return callWrapper(getService().createTopic(projectName, topicName, request));
    }

    @Override
    public UpdateTopicResult updateTopic(String projectName, String topicName, String comment) {
        return updateTopic(projectName, topicName, -1, comment);
    }

    @Override
    public UpdateTopicResult updateTopic(String projectName, String topicName, int lifeCycle, String comment) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);
        FormatUtils.checkComment(comment);
        if (lifeCycle == 0) {
            throw new InvalidParameterException("LifeCycle is invalid");
        }

        final UpdateTopicRequest request = new UpdateTopicRequest()
                .setComment(comment);
        if (lifeCycle > 0) {
            request.setLifeCycle(lifeCycle);
        }
        return callWrapper(getService().updateTopic(projectName, topicName, request));
    }

    @Override
    public UpdateTopicResult updateTopic(String projectName, String topicName, TopicOption topicOption) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);

        UpdateTopicRequest request = new UpdateTopicRequest();
        if (topicOption.getLifeCycle() > 0) {
            request.setLifeCycle(topicOption.getLifeCycle());
        }

        if (topicOption.getComment() != null) {
            FormatUtils.checkComment(topicOption.getComment());
            request.setComment(topicOption.getComment());
        }

        if (topicOption.getEnableSchemaRegistry() != null) {
            request.setEnableSchemaRegistry(topicOption.getEnableSchemaRegistry());
        }

        if (topicOption.getCompressType() != null) {
            request.setCompressType(topicOption.getCompressType());
        }

        if (topicOption.getRecordSchema() != null) {
            request.setRecordSchema(topicOption.getRecordSchema());
        }
        return callWrapper(getService().updateTopic(projectName, topicName, request));
    }

    @Override
    public GetTopicResult getTopic(String projectName, String topicName) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);

        GetTopicResult result = callWrapper(getService().getTopic(projectName, topicName));
        if (result != null) {
            result.setProjectName(projectName);
            result.setTopicName(topicName);
        }
        return result;
    }

    @Override
    public DeleteTopicResult deleteTopic(String projectName, String topicName) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);
        return callWrapper(getService().deleteTopic(projectName, topicName));
    }

    @Override
    public ListTopicResult listTopic(String projectName) {
        return listTopic(projectName, null);
    }

    @Override
    public ListTopicResult listTopic(String projectName, String filter) {
        FormatUtils.checkProjectName(projectName);
        return callWrapper(getService().listTopic(projectName, filter));
    }

    @Override
    public ListShardResult listShard(String projectName, String topicName) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);

        ListShardResult result = callWrapper(getService().listShard(projectName, topicName));
        if (result != null) {
            for (ShardEntry entry : result.getShards()) {
                if (MAX_SHARD_ID.equals(entry.getLeftShardId())) {
                    entry.setLeftShardId(null);
                }
                if (MAX_SHARD_ID.equals(entry.getRightShardId())) {
                    entry.setRightShardId(null);
                }
            }
        }
        return result;
    }

    @Override
    public SplitShardResult splitShard(String projectName, String topicName, String shardId) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);
        FormatUtils.checkShardId(shardId);

        String splitKey = getSplitKey(projectName, topicName, shardId);
        return splitShard(projectName, topicName, shardId, splitKey);
    }

    private String getSplitKey(String projectName, String topicName, String shardId) {
        String splitKey = null;
        ListShardResult originShards = listShard(projectName, topicName);
        for (ShardEntry entry : originShards.getShards()) {
            if (shardId.equalsIgnoreCase(entry.getShardId())) {
                if (entry.getState() != ShardState.ACTIVE) {
                    throw new OperationDeniedException("Only active shard can be split");
                }

                try {
                    splitKey = KeyRangeUtils.trivialSplit(entry.getBeginHashKey(), entry.getEndHashKey());
                } catch (Exception e) {
                    throw new DatahubClientException(e.getMessage());
                }
            }
        }

        if (splitKey == null) {
            throw new DatahubClientException("Shard not exist");
        }

        return splitKey;
    }

    @Override
    public SplitShardResult splitShard(String projectName, String topicName, String shardId, String splitKey) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);
        FormatUtils.checkShardId(shardId);

        final SplitShardRequest request = new SplitShardRequest()
                .setShardId(shardId)
                .setSplitKey(splitKey);

        return callWrapper(getService().splitShard(projectName, topicName, request));
    }

    @Override
    public MergeShardResult mergeShard(String projectName, String topicName, String shardId, String adjacentShardId) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);
        FormatUtils.checkShardId(shardId);
        FormatUtils.checkShardId(adjacentShardId);

        final MergeShardRequest request = new MergeShardRequest()
                .setShardId(shardId)
                .setAdjacentShardId(adjacentShardId);
        return callWrapper(getService().mergeShard(projectName, topicName, request));
    }

    @Override
    public ExtendShardResult extendShard(String projectName, String topicName, int shardCount) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);
        if (shardCount <= 0) {
            throw new InvalidParameterException("ShardCount value is invalid");
        }

        final ExtendShardRequest request = new ExtendShardRequest().setShardCount(shardCount)
                .setExtendMode(ExtendShardRequest.ExtendMode.TO);
        return callWrapper(getService().extendShard(projectName, topicName, request));
    }

    @Override
    public GetCursorResult getCursor(String projectName, String topicName, String shardId, CursorType type) {
        return getCursor(projectName, topicName, shardId, type, -1, false);
    }

    @Override
    public GetCursorResult getCursor(String projectName, String topicName, String shardId, CursorType type, boolean detail) {
        return getCursor(projectName, topicName, shardId, type, -1, detail);
    }

    @Override
    public GetCursorResult getCursor(String projectName, String topicName, String shardId, CursorType type, long parameter) {
        return getCursor(projectName, topicName, shardId, type, parameter, false);
    }

    @Override
    public GetCursorResult getCursor(String projectName, String topicName, String shardId, CursorType type, long param, boolean detail) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);
        FormatUtils.checkShardId(shardId);

        if (type == null) {
            throw new InvalidParameterException("Type is null");
        }

        if ((type == CursorType.SEQUENCE || type == CursorType.SYSTEM_TIME) && param == -1) {
            throw new InvalidParameterException("Cursor type or parameter is invalid");
        }

        final GetCursorRequest request = new GetCursorRequest()
                                                 .setType(type)
                                                 .setParameter(param)
                                                 .setDetail(detail);
        return callWrapper(getService().getCursor(projectName, topicName, shardId, request));
    }

    @Override
    public AppendFieldResult appendField(String projectName, String topicName, Field field) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);

        if (field == null || !field.isAllowNull()) {
            throw new InvalidParameterException("append field must allow null value");
        }

        final AppendFieldRequest request = new AppendFieldRequest().setFieldName(field.getName()).setFieldType(field.getType());
        return callWrapper(getService().appendField(projectName, topicName, request));
    }

    @Override
    public AppendFieldResult appendField(String projectName, String topicName, List<Field> fields) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);
        if (fields == null || fields.isEmpty()) {
            throw new InvalidParameterException("append fields can not be null");
        }

        for (Field field : fields) {
            if (field == null || !field.isAllowNull()) {
                throw new InvalidParameterException("append field must allow null value");
            }
        }

        final AppendFieldRequest request = new AppendFieldRequest().setFields(fields);
        return callWrapper(getService().appendField(projectName, topicName, request));
    }

    @Override
    public GetMeterInfoResult getMeterInfo(String projectName, String topicName, String shardId) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);
        FormatUtils.checkShardId(shardId);

        final GetMeterInfoRequest request = new GetMeterInfoRequest();
        return callWrapper(getService().getMeterInfo(projectName, topicName, shardId, request));
    }

    @Override
    public CreateConnectorResult createConnector(String projectName, String topicName, ConnectorType connectorType, List<String> columnFields, ConnectorConfig config) {
        return createConnector(projectName, topicName, connectorType, -1, columnFields, config);
    }

    @Override
    public CreateConnectorResult createConnector(String projectName, String topicName, ConnectorType connectorType, long sinkStartTime, List<String> columnFields, ConnectorConfig config) {
        return createConnector(projectName, topicName, connectorType, sinkStartTime, columnFields, config, null);
    }

    @Override
    public CreateConnectorResult createConnector(String projectName, String topicName, ConnectorType connectorType, long sinkStartTime, List<String> columnFields, ConnectorConfig config, Map<String, String> columnNameMap) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);
        if (config == null) {
            throw new InvalidParameterException("Config is null");
        }

        final CreateConnectorRequest request = new CreateConnectorRequest()
                .setSinkStartTime(sinkStartTime)
                .setColumnFields(columnFields)
                .setType(connectorType)
                .setConfig(config)
                .setColumnNameMap(columnNameMap);
        return callWrapper(getService().createConnector(projectName, topicName,
                connectorType.name().toLowerCase(), request));
    }

    @Override
    public GetConnectorResult getConnector(String projectName, String topicName, String connectorId) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);
        if (connectorId == null) {
            throw new InvalidParameterException("ConnectorId is null");
        }

        return callWrapper(getService().getConnector(projectName, topicName, connectorId));
    }

    @Override
    public GetConnectorResult getConnector(String projectName, String topicName, ConnectorType connectorType) {
        return getConnector(projectName, topicName, connectorType.name().toLowerCase());
    }

    @Override
    public UpdateConnectorResult updateConnector(String projectName, String topicName, String connectorId, ConnectorConfig config) {
        return updateConnector(projectName, topicName, connectorId, config, null, null);
    }

    @Override
    public UpdateConnectorResult updateConnector(String projectName, String topicName, String connectorId, List<String> columnFields) {
        return updateConnector(projectName, topicName, connectorId, null, null, columnFields);
    }

    @Override
    public UpdateConnectorResult updateConnector(String projectName, String topicName, String connectorId, Map<String, String> columnNameMap) {
        return updateConnector(projectName, topicName, connectorId, null, columnNameMap, null);
    }

    @Override
    public UpdateConnectorResult updateConnector(String projectName, String topicName, String connectorId, ConnectorConfig config, Map<String, String> columnNameMap, List<String> columnFields) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);
        if (connectorId == null) {
            throw new InvalidParameterException("ConnectorId is null");
        }

        final UpdateConnectorRequest request = new UpdateConnectorRequest().setConfig(config).setColumnNameMap(columnNameMap).setColumnFields(columnFields);
        return callWrapper(getService().updateConnector(projectName, topicName, connectorId, request));
    }

    @Override
    public UpdateConnectorResult updateConnector(String projectName, String topicName, ConnectorType connectorType, ConnectorConfig config) {
        return updateConnector(projectName, topicName, connectorType.name().toLowerCase(), config);
    }

    @Override
    public ListConnectorResult listConnector(String projectName, String topicName) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);

        return callWrapper(getService().listConnector(projectName, topicName));
    }

    @Override
    public DeleteConnectorResult deleteConnector(String projectName, String topicName, String connectorId) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);
        if (connectorId == null) {
            throw new InvalidParameterException("ConnectorId is null");
        }

        return callWrapper(getService().deleteConnector(projectName, topicName, connectorId));
    }

    @Override
    public DeleteConnectorResult deleteConnector(String projectName, String topicName, ConnectorType connectorType) {
        return deleteConnector(projectName, topicName, connectorType.name().toLowerCase());
    }

    @Override
    public GetConnectorDoneTimeResult getConnectorDoneTime(String projectName, String topicName, String connectorId) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);

        return callWrapper(getService().getConnectorDoneTime(projectName, topicName, connectorId));
    }

    @Override
    public GetConnectorDoneTimeResult getConnectorDoneTime(String projectName, String topicName, ConnectorType connectorType) {
        return getConnectorDoneTime(projectName, topicName, connectorType.name().toLowerCase());
    }

    @Override
    public ReloadConnectorResult reloadConnector(String projectName, String topicName, String connectorId) {
        return reloadConnector(projectName, topicName, connectorId, null);
    }

    @Override
    public ReloadConnectorResult reloadConnector(String projectName, String topicName, ConnectorType connectorType) {
        return reloadConnector(projectName, topicName, connectorType.name().toLowerCase(), null);
    }

    @Override
    public ReloadConnectorResult reloadConnector(String projectName, String topicName, ConnectorType connectorType, String shardId) {
        return reloadConnector(projectName, topicName, connectorType.name().toLowerCase(), shardId);
    }

    @Override
    public ReloadConnectorResult reloadConnector(String projectName, String topicName, String connectorId, String shardId) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);
        if (connectorId == null) {
            throw new InvalidParameterException("ConnectorId is null");
        }

        final ReloadConnectorRequest request = new ReloadConnectorRequest().setShardId(shardId);
        return callWrapper(getService().reloadConnector(projectName, topicName, connectorId, request));
    }

    @Override
    public UpdateConnectorStateResult updateConnectorState(String projectName, String topicName, String connectorId, ConnectorState connectorState) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);
        if (ConnectorState.CREATED == connectorState) {
            throw new InvalidParameterException("connectorState is invalid");
        }

        final UpdateConnectorStateRequest request = new UpdateConnectorStateRequest().setState(connectorState);
        return callWrapper(getService().updateConnectorState(projectName, topicName, connectorId, request));
    }

    @Override
    public UpdateConnectorStateResult updateConnectorState(String projectName, String topicName, ConnectorType connectorType, ConnectorState connectorState) {
        return updateConnectorState(projectName, topicName, connectorType.name().toLowerCase(), connectorState);
    }

    @Override
    public UpdateConnectorOffsetResult updateConnectorOffset(String projectName, String topicName, String connectorId, String shardId, ConnectorOffset offset) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);
        if (shardId != null) {
            FormatUtils.checkShardId(shardId);
        }

        final UpdateConnectorOffsetRequest request = new UpdateConnectorOffsetRequest().setShardId(shardId)
                .setTimestamp(offset.getTimestamp()).setSequence(offset.getSequence());
        return callWrapper(getService().updateConnectorOffset(projectName, topicName, connectorId, request));
    }

    @Override
    public UpdateConnectorOffsetResult updateConnectorOffset(String projectName, String topicName, ConnectorType connectorType, String shardId, ConnectorOffset offset) {
        return updateConnectorOffset(projectName, topicName, connectorType.name().toLowerCase(), shardId, offset);
    }

    @Override
    public GetConnectorShardStatusResult getConnectorShardStatus(String projectName, String topicName, String connectorId) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);

        if (connectorId == null) {
            throw new InvalidParameterException("ConnectorId is null");
        }

        final GetConnectorShardStatusRequest request = new GetConnectorShardStatusRequest();
        return callWrapper(getService().getConnectorShardStatus(projectName, topicName, connectorId, request));
    }

    @Override
    public GetConnectorShardStatusResult getConnectorShardStatus(String projectName, String topicName, ConnectorType connectorType) {
        return getConnectorShardStatus(projectName, topicName, connectorType.name().toLowerCase());
    }

    @Override
    public ConnectorShardStatusEntry getConnectorShardStatus(String projectName, String topicName, String connectorId, String shardId) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);
        FormatUtils.checkShardId(shardId);

        if (connectorId == null) {
            throw new InvalidParameterException("ConnectorId is null");
        }

        final GetConnectorShardStatusRequest request = new GetConnectorShardStatusRequest().setShardId(shardId);
        return callWrapper(getService().getConnectorShardStatusByShard(projectName, topicName, connectorId, request));
    }

    @Override
    public ConnectorShardStatusEntry getConnectorShardStatus(String projectName, String topicName, ConnectorType connectorType, String shardId) {
        return getConnectorShardStatus(projectName, topicName, connectorType.name().toLowerCase(), shardId);
    }

    @Override
    public AppendConnectorFieldResult appendConnectorField(String projectName, String topicName, String connectorId, String fieldName) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);
        if (connectorId == null) {
            throw new InvalidParameterException("ConnectorId is null");
        }

        if (StringUtils.isEmpty(fieldName)) {
            throw new InvalidParameterException("FieldName is invalid");
        }

        final AppendConnectorFieldRequest request = new AppendConnectorFieldRequest().setFieldName(fieldName.toLowerCase());
        return callWrapper(getService().appendConnectorField(projectName, topicName, connectorId, request));
    }

    @Override
    public AppendConnectorFieldResult appendConnectorField(String projectName, String topicName, ConnectorType connectorType, String fieldName) {
        return appendConnectorField(projectName, topicName, connectorType.name().toLowerCase(), fieldName);
    }

    @Override
    public CreateSubscriptionResult createSubscription(String projectName, String topicName, String comment) {
        return createSubscription(projectName, topicName, null, comment);
    }

    public CreateSubscriptionResult createSubscription(String projectName, String topicName, String subId, String comment) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);
        FormatUtils.checkComment(comment);

        final CreateSubscriptionRequest request = new CreateSubscriptionRequest().setComment(comment);

        if (!StringUtils.isEmpty(subId)) {
            FormatUtils.checkSubId(subId);
            request.setSubId(subId);
        }

        return callWrapper(getService().createSubscription(projectName, topicName, request));
    }

    @Override
    public GetSubscriptionResult getSubscription(String projectName, String topicName, String subId) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);

        if (StringUtils.isEmpty(subId)) {
            throw new InvalidParameterException("SubId format is invalid");
        }

        return callWrapper(getService().getSubscription(projectName, topicName, subId));
    }

    @Override
    public DeleteSubscriptionResult deleteSubscription(String projectName, String topicName, String subId) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);
        if (StringUtils.isEmpty(subId)) {
            throw new InvalidParameterException("SubId format is invalid");
        }
        return callWrapper(getService().deleteSubscription(projectName, topicName, subId));
    }

    @Override
    public ListSubscriptionResult listSubscription(String projectName, String topicName, int pageNum, int pageSize) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);
        if (pageNum <= 0 || pageSize <= 0) {
            throw new InvalidParameterException("Page format is invalid");
        }

        final ListSubscriptionRequest request = new ListSubscriptionRequest()
                .setPageNum(pageNum)
                .setPageSize(pageSize);
        return callWrapper(getService().listSubscription(projectName, topicName, request));
    }

    @Override
    public ListSubscriptionWithTokenResult listSubscription(String projectName, String topicName, String token, int pageSize) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);
        if (pageSize <= 0) {
            throw new InvalidParameterException("Page size format is invalid");
        }

        final ListSubscriptionWithTokenRequest request = new ListSubscriptionWithTokenRequest()
                .setToken(token)
                .setPageSize(pageSize);
        return callWrapper(getService().listSubscription(projectName, topicName, request));
    }

    @Override
    public UpdateSubscriptionResult updateSubscription(String projectName, String topicName, String subId, String comment) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);
        FormatUtils.checkComment(comment);
        if (StringUtils.isEmpty(subId)) {
            throw new InvalidParameterException("SubId format is invalid");
        }

        final UpdateSubscriptionRequest request = new UpdateSubscriptionRequest()
                .setComment(comment);
        return callWrapper(getService().updateSubscription(projectName, topicName,
                subId, request));
    }

    @Override
    public UpdateSubscriptionStateResult updateSubscriptionState(String projectName, String topicName, String subId, SubscriptionState state) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);
        if (StringUtils.isEmpty(subId)) {
            throw new InvalidParameterException("SubId format is invalid");
        }

        if (state == null) {
            throw new InvalidParameterException("State is null");
        }

        final UpdateSubscriptionRequest request = new UpdateSubscriptionRequest()
                .setState(state);
        return callWrapper(getService().updateSubscriptionState(projectName, topicName, subId, request));
    }

    @Override
    public OpenSubscriptionSessionResult openSubscriptionSession(String projectName, String topicName, String subId, List<String> shardIds) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);
        if (StringUtils.isEmpty(subId)) {
            throw new InvalidParameterException("SubId format is invalid");
        }

        if (shardIds == null || shardIds.isEmpty()) {
            throw new InvalidParameterException("ShardIds is null");
        }

        final OpenSubscriptionSessionRequest request = new OpenSubscriptionSessionRequest().setShardIds(shardIds);
        return callWrapper(getService().openSubscriptionSession(projectName, topicName, subId, request));
    }

    @Override
    public GetSubscriptionOffsetResult getSubscriptionOffset(String projectName, String topicName, String subId, List<String> shardIds) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);
        if (StringUtils.isEmpty(subId)) {
            throw new InvalidParameterException("SubId format is invalid");
        }

        final GetSubscriptionOffsetRequest request = new GetSubscriptionOffsetRequest().setShardIds(shardIds);
        return callWrapper(getService().getSubscriptionOffset(projectName, topicName, subId, request));
    }

    @Override
    public CommitSubscriptionOffsetResult commitSubscriptionOffset(String projectName, String topicName, String subId, Map<String, SubscriptionOffset> offsets) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);
        if (StringUtils.isEmpty(subId)) {
            throw new InvalidParameterException("SubId format is invalid");
        }

        if (offsets == null || offsets.isEmpty()) {
            throw new InvalidParameterException("Offsets is null");
        }

        final CommitSubscriptionOffsetRequest request = new CommitSubscriptionOffsetRequest().setOffsets(offsets);
        return callWrapper(getService().commitSubscriptionOffset(projectName, topicName, subId, request));
    }

    @Override
    public ResetSubscriptionOffsetResult resetSubscriptionOffset(String projectName, String topicName, String subId, Map<String, SubscriptionOffset> offsets) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);
        if (StringUtils.isEmpty(subId)) {
            throw new InvalidParameterException("SubId format is invalid");
        }

        if (offsets == null || offsets.isEmpty()) {
            throw new InvalidParameterException("Offsets is null");
        }

        final ResetSubscriptionOffsetRequest request = new ResetSubscriptionOffsetRequest().setOffsets(offsets);
        return callWrapper(getService().resetSubscriptionOffset(projectName, topicName, subId, request));
    }

    @Override
    public HeartbeatResult heartbeat(String projectName, String topicName, String consumerGroup, String consumerId, long versionId, List<String> holdShardList, List<String> readEndShardList) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);
        if (StringUtils.isEmpty(consumerGroup)) {
            throw new InvalidParameterException("ConsumerGroup format is invalid");
        }

        if (holdShardList == null) {
            throw new InvalidParameterException("HoldShardList is null");
        }

        final HeartbeatRequest request = new HeartbeatRequest().setConsumerId(consumerId).setVersionId(versionId)
                .setHoldShardList(holdShardList).setReadEndShardList(readEndShardList);
        return callWrapper(getService().heartbeat(projectName, topicName, consumerGroup, request));
    }

    @Override
    public JoinGroupResult joinGroup(String projectName, String topicName, String consumerGroup, long sessionTimeout) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);
        if (StringUtils.isEmpty(consumerGroup)) {
            throw new InvalidParameterException("ConsumerGroup format is invalid");
        }

        final JoinGroupRequest request = new JoinGroupRequest().setSessionTimeout(sessionTimeout);
        return callWrapper(getService().joinGroup(projectName, topicName, consumerGroup, request));
    }

    @Override
    public SyncGroupResult syncGroup(String projectName, String topicName, String consumerGroup, String consumerId, long versionId, List<String> releaseShardList, List<String> readEndShardList) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);
        if (StringUtils.isEmpty(consumerGroup)) {
            throw new InvalidParameterException("ConsumerGroup format is invalid");
        }
        final SyncGroupRequest request = new SyncGroupRequest().setConsumerId(consumerId).setVersionId(versionId)
                .setReleaseShardList(releaseShardList).setReadEndShardList(readEndShardList);
        return callWrapper(getService().syncGroup(projectName, topicName, consumerGroup, request));
    }

    @Override
    public LeaveGroupResult leaveGroup(String projectName, String topicName, String consumerGroup, String consumerId, long versionId) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);
        if (StringUtils.isEmpty(consumerGroup)) {
            throw new InvalidParameterException("ConsumerGroup format is invalid");
        }
        final LeaveGroupRequest request = new LeaveGroupRequest().setConsumerId(consumerId).setVersionId(versionId);
        return callWrapper(getService().leaveGroup(projectName, topicName, consumerGroup, request));
    }

    @Override
    public CreateAlarmRuleResult createAlarmRule(String projectName, String topicName, AlarmRule alarmRule) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);
        if (alarmRule == null) {
            throw new InvalidParameterException("AlarmRule is null");
        }

        final CreateAlarmRuleRequest request = new CreateAlarmRuleRequest()
                .setAlarmType(alarmRule.getAlarmType()).setRule(alarmRule);
        return callWrapper(getService().createAlarmRule(projectName, topicName, request));
    }

    @Override
    public UpdateAlarmRuleResult updateAlarmRule(String projectName, String topicName, String alarmId, AlarmRule alarmRule) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);
        if (StringUtils.isEmpty(alarmId)) {
            throw new InvalidParameterException("AlarmId format is invalid");
        }

        if (alarmRule == null) {
            throw new InvalidParameterException("AlarmRule is null");
        }

        final UpdateAlarmRuleRequest request = new UpdateAlarmRuleRequest().setRule(alarmRule);
        return callWrapper(getService().updateAlarmRule(projectName, topicName, alarmId, request));
    }

    @Override
    public GetAlarmRuleResult getAlarmRule(String projectName, String topicName, String alarmId) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);
        if (StringUtils.isEmpty(alarmId)) {
            throw new InvalidParameterException("AlarmId format is invalid");
        }

        return callWrapper(getService().getAlarmRule(projectName, topicName, alarmId));
    }

    @Override
    public DeleteAlarmRuleResult deleteAlarmRule(String projectName, String topicName, String alarmId) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);
        if (StringUtils.isEmpty(alarmId)) {
            throw new InvalidParameterException("AlarmId format is invalid");
        }

        return callWrapper(getService().deleteAlarmRule(projectName, topicName, alarmId));
    }

    @Override
    public ListAlarmRuleResult listAlarmRule(String projectName, String topicName) {
        return listAlarmRule(projectName, topicName, -1, -1);
    }

    @Override
    public ListAlarmRuleResult listAlarmRule(String projectName, String topicName, int pageIndex, int pageSize) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);
        final ListAlarmRuleRequest request = new ListAlarmRuleRequest();
        if (pageIndex > 0 && pageSize > 0) {
            request.setPageIndex(pageIndex);
            request.setPageSize(pageSize);
        }
        return callWrapper(getService().listAlarmRule(projectName, topicName, request));
    }

    @Override
    public ListMetaLogResult listMetaLog(String projectName, String topicName, int pageIndex, int pageSize) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);
        if (pageIndex < 1) {
            throw new InvalidParameterException("PageIndex must larger than 1");
        }

        if (pageSize < 1) {
            throw new InvalidParameterException("PageSize must larger than 1");
        }

        final ListMetaLogRequest request = new ListMetaLogRequest()
                .setPageIndex(pageIndex)
                .setPageSize(pageSize);

        return callWrapper(getService().listMetaLog(projectName, topicName, request));
    }

    public ListTopicSchemaResult listTopicSchema(String projectName, String topicName) {
        return listTopicSchema(projectName, topicName, -1, -1);
    }

    @Override
    public ListTopicSchemaResult listTopicSchema(String projectName, String topicName, int pageNumber, int pageSize) {
        final ListTopicSchemaRequest request = new ListTopicSchemaRequest().setPageNumber(pageNumber).setPageSize(pageSize);
        return callWrapper(getService().listTopicSchema(projectName, topicName, request));
    }

    @Override
    public GetTopicSchemaResult getTopicSchema(String projectName, String topicName, int versionId) {
        return getTopicSchema(projectName, topicName, null, versionId);
    }

    @Override
    public GetTopicSchemaResult getTopicSchema(String projectName, String topicName, RecordSchema schema) {
        return getTopicSchema(projectName, topicName, schema, -1);
    }

    private GetTopicSchemaResult getTopicSchema(String projectName, String topicName, RecordSchema schema, int versionId) {
        final GetTopicSchemaRequest request = new GetTopicSchemaRequest().setVersionId(versionId).setRecordSchema(schema);
        return callWrapper(getService().getTopicSchema(projectName, topicName, request));
    }

    @Override
    public RegisterTopicSchemaResult registerTopicSchema(String projectName, String topicName, RecordSchema schema) {
        final RegisterTopicSchemaRequest request = new RegisterTopicSchemaRequest().setRecordSchema(schema);
        return callWrapper(getService().registerTopicSchema(projectName, topicName, request));
    }

    @Override
    public DeleteTopicSchemaResult deleteTopicSchema(String projectName, String topicName, int versionId){
        final DeleteTopicSchemaRequest request = new DeleteTopicSchemaRequest().setVersionId(versionId);
        return callWrapper(getService().deleteTopicSchema(projectName, topicName, request));
    }

    @Override
    public ListKafkaGroupResult listKafkaGroup(String projectName) {
        FormatUtils.checkProjectName(projectName);
        return callWrapper(getService().listKafkaGroup(projectName));
    }

    @Override
    public CreateKafkaGroupResult createKafkaGroup(String projectName, String groupName, String comment) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkKafkaGroupName(groupName);
        FormatUtils.checkComment(comment);

        final CreateKafkaGroupRequest request = new CreateKafkaGroupRequest()
                .setComment(comment);

        return callWrapper(getService().createKafkaGroup(projectName, groupName, request));
    }

    @Override
    public UpdateKafkaGroupResult updateKafkaGroup(String projectName, String groupName, String comment) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkKafkaGroupName(groupName);
        FormatUtils.checkComment(comment);

        final UpdateKafkaGroupRequest request = new UpdateKafkaGroupRequest()
                .setComment(comment);

        return callWrapper(getService().updateKafkaGroup(projectName, groupName, request));
    }

    @Override
    public GetKafkaGroupResult getKafkaGroup(String projectName, String groupName) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkKafkaGroupName(groupName);

        GetKafkaGroupResult result = callWrapper(getService().getKafkaGroup(projectName, groupName));
        if (result != null) {
            result.setProjectName(projectName).setGroupName(groupName);
        }
        return result;
    }

    @Override
    public DeleteKafkaGroupResult deleteKafkaGroup(String projectName, String groupName) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkKafkaGroupName(groupName);

        return callWrapper(getService().deleteKafkaGroup(projectName, groupName));
    }

    @Override
    public ListSubscriptionByKafkaGroupResult listSubscriptionByKafkaGroup(String projectName, String groupName) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkKafkaGroupName(groupName);
        final ListSubscriptionByKafkaGroupRequest request = new ListSubscriptionByKafkaGroupRequest();

        return callWrapper(getService().listSubscriptionByKafkaGroup(projectName, groupName, request));
    }

    @Override
    public ListTopicByKafkaGroupResult listTopicByKafkaGroup(String projectName, String groupName) {
        ListSubscriptionByKafkaGroupResult subResult = listSubscriptionByKafkaGroup(projectName, groupName);

        ListTopicByKafkaGroupResult result = new ListTopicByKafkaGroupResult();
        result.setRequestId(subResult.getRequestId());

        List<String> topics = new ArrayList<>();
        for (SubscriptionEntry entry : subResult.getSubscriptions()) {
            topics.add(entry.getTopicName());
        }

        return result.setTopicNames(topics);
    }

    @Override
    public UpdateTopicsForKafkaGroupResult updateTopicsForKafkaGroup(String projectName, String groupName, List<String> topics, UpdateKafkaGroupMode mode) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkKafkaGroupName(groupName);
        if (topics.isEmpty()) {
            throw new InvalidParameterException("Topic list is empty");
        }

        final UpdateTopicsForKafkaGroupRequest request = new UpdateTopicsForKafkaGroupRequest()
                .setMode(mode)
                .setTopics(topics);

        return callWrapper(getService().updateTopicsForKafkaGroup(projectName, groupName, request));
    }

    @Override
    public GetTopicMetricResult getMetric(String projectName, String topicName, long startTime, long endTime) {
        return getMetric(projectName, topicName, startTime, endTime, null, TimeGranularity.DEFAULT, AggType.AVG);
    }

    @Override
    public GetTopicMetricResult getMetric(String projectName, String topicName, long startTime, long endTime,
                                          List<MetricType> metricTypes, TimeGranularity timeGranularity, AggType aggType) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);

        final GetTopicMetricRequest request = new GetTopicMetricRequest()
                                                      .setStartTime(startTime)
                                                      .setEndTime(endTime)
                                                      .setMetricTypes(metricTypes)
                                                      .setTimeGranularity(timeGranularity)
                                                      .setAggType(aggType);
        return callWrapper(getService().getTopicMetric(projectName, topicName, request));
    }


    @Override
    public GetTokenResult getReadToken(String projectName, String topicName, String subId, long duration) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);

        if (StringUtils.isEmpty(subId)) {
            throw new InvalidParameterException("SubId format is invalid");
        }

        final GetTokenRequest request = new GetTokenRequest().setDuration(duration);
        return callWrapper(getService().getReadToken(projectName, topicName, subId, request));
    }

    @Override
    public GetTokenResult getWriteToken(String projectName, String topicName, long duration) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);

        final GetTokenRequest request = new GetTokenRequest().setDuration(duration);
        return callWrapper(getService().getWriteToken(projectName, topicName, request));
    }

    @Override
    public GetCursorResult getCursor(String projectName, String topicName, String shardId, CursorType type, long param, String subId, String token) {
        return getCursor(projectName, topicName, shardId, type, param, subId, token, false);
    }

    @Override
    public GetCursorDetailResult getCursor(String projectName, String topicName, String shardId, CursorType type,
                                           long param, String subId, String token, boolean detail) {
        FormatUtils.checkProjectName(projectName);
        FormatUtils.checkTopicName(topicName);
        FormatUtils.checkShardId(shardId);

        if (type == null) {
            throw new InvalidParameterException("Type is null");
        }

        if ((type == CursorType.SEQUENCE || type == CursorType.SYSTEM_TIME) && param == -1) {
            throw new InvalidParameterException("Cursor type or parameter is invalid");
        }

        if (StringUtils.isEmpty(subId)) {
            throw new InvalidParameterException("SubId is empty");
        }

        if (StringUtils.isEmpty(token)) {
            throw new InvalidParameterException("Token is empty");
        }

        final GetCursorRequest request = new GetCursorRequest()
                .setType(type)
                .setParameter(param)
                .setDetail(detail);

        Map<String, String> headers = new HashMap<>();
        if (!StringUtils.isEmpty(subId)) {
            headers.put(DatahubConstant.X_DATAHUB_SUB_ID, subId);
        }
        if (!StringUtils.isEmpty(token)) {
            headers.put(DatahubConstant.X_DATAHUB_ACCESS_TOKEN, token);
        }

        return callWrapper(getService().getCursor(projectName, topicName, shardId, request, headers));
    }
}
