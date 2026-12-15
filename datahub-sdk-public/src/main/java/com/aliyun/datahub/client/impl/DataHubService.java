package com.aliyun.datahub.client.impl;

import com.aliyun.datahub.client.common.DatahubConstant;
import com.aliyun.datahub.client.impl.request.*;
import com.aliyun.datahub.client.impl.request.protobuf.GetBatchRecordsRequestPB;
import com.aliyun.datahub.client.impl.request.protobuf.GetRecordsRequestPB;
import com.aliyun.datahub.client.impl.request.protobuf.PutBatchRecordsRequestPB;
import com.aliyun.datahub.client.impl.request.protobuf.PutRecordsRequestPB;
import com.aliyun.datahub.client.model.*;
import com.aliyun.datahub.client.model.protobuf.GetBatchRecordsResultPB;
import com.aliyun.datahub.client.model.protobuf.GetRecordsResultPB;
import com.aliyun.datahub.client.model.protobuf.PutRecordsResultPB;
import retrofit2.Call;
import retrofit2.http.*;

import java.util.Map;

public interface DataHubService {
    @GET("projects")
    Call<ListProjectResult> listProject(@Query("filter") String filter);

    @GET("projects/{projectName}")
    Call<GetProjectResult> getProject(@Path("projectName") String projectName);

    @POST("projects/{projectName}")
    Call<CreateProjectResult> createProject(@Path("projectName") String projectName, @Body CreateProjectRequest request);

    @PUT("projects/{projectName}")
    Call<UpdateProjectResult> updateProject(@Path("projectName") String projectName, @Body UpdateProjectRequest request);

    @PUT("projects/{projectName}")
    Call<UpdateProjectVpcWhitelistResult> updateProject(@Path("projectName") String projectName, @Body UpdateProjectVpcWhiteListRequest request);

    @DELETE("projects/{projectName}")
    Call<DeleteProjectResult> deleteProject(@Path("projectName") String projectName);

    @POST("projects/{projectName}/topics/{topicName}")
    Call<CreateTopicResult> createTopic(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                        @Body CreateTopicRequest request);

    @PUT("projects/{projectName}/topics/{topicName}")
    Call<UpdateTopicResult> updateTopic(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                        @Body UpdateTopicRequest request);

    @GET("projects/{projectName}/topics/{topicName}")
    Call<GetTopicResult> getTopic(@Path("projectName") String projectName, @Path("topicName") String topicName);

    @DELETE("projects/{projectName}/topics/{topicName}")
    Call<DeleteTopicResult> deleteTopic(@Path("projectName") String projectName, @Path("topicName") String topicName);

    @GET("projects/{projectName}/topics")
    Call<ListTopicResult> listTopic(@Path("projectName") String projectName, @Query("filter") String filter);

    @GET("projects/{projectName}/topics/{topicName}/shards")
    Call<ListShardResult> listShard(@Path("projectName") String projectName, @Path("topicName") String topicName);

    @POST("projects/{projectName}/topics/{topicName}/shards")
    Call<SplitShardResult> splitShard(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                      @Body SplitShardRequest request);

    @POST("projects/{projectName}/topics/{topicName}/shards")
    Call<MergeShardResult> mergeShard(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                      @Body MergeShardRequest request);

    @POST("projects/{projectName}/topics/{topicName}/shards")
    Call<ExtendShardResult> extendShard(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                        @Body ExtendShardRequest request);

    @POST("projects/{projectName}/topics/{topicName}/shards/{shardId}")
    Call<GetCursorResult> getCursor(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                    @Path("shardId") String shardId,
                                    @Body GetCursorRequest request);

    @POST("projects/{projectName}/topics/{topicName}/shards")
    @Headers(DatahubConstant.X_DATAHUB_REQUEST_ACTION + ":pub")
    Call<PutRecordsResultPB> putPbRecords(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                          @Body PutRecordsRequestPB request);

    @POST("projects/{projectName}/topics/{topicName}/shards/{shardId}")
    @Headers(DatahubConstant.X_DATAHUB_REQUEST_ACTION + ":pub")
    Call<PutRecordsByShardResult> putPbRecordsByShard(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                                      @Path("shardId") String shardId, @Body PutRecordsRequestPB request);

    @POST("projects/{projectName}/topics/{topicName}/shards/{shardId}")
    @Headers(DatahubConstant.X_DATAHUB_REQUEST_ACTION + ":pub")
    Call<PutRecordsByShardResult> putBatchRecordsByShard(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                                         @Path("shardId") String shardId, @Body PutBatchRecordsRequestPB request);

    @POST("projects/{projectName}/topics/{topicName}/shards/{shardId}")
    @Headers(DatahubConstant.X_DATAHUB_REQUEST_ACTION + ":sub")
    Call<GetRecordsResultPB> getPBRecords(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                          @Path("shardId") String shardId, @Body GetRecordsRequestPB request);

    @POST("projects/{projectName}/topics/{topicName}/shards/{shardId}")
    @Headers(DatahubConstant.X_DATAHUB_REQUEST_ACTION + ":sub")
    Call<GetBatchRecordsResultPB> getBatchRecords(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                                  @Path("shardId") String shardId, @Body GetBatchRecordsRequestPB request);

    @POST("projects/{projectName}/topics/{topicName}")
    Call<AppendFieldResult> appendField(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                        @Body AppendFieldRequest request);

    @POST("projects/{projectName}/topics/{topicName}/shards/{shardId}")
    Call<GetMeterInfoResult> getMeterInfo(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                          @Path("shardId") String shardId,
                                          @Body GetMeterInfoRequest request);

    @GET("projects/{projectName}/topics/{topicName}/connectors?mode=id")
    Call<ListConnectorResult> listConnector(@Path("projectName") String projectName, @Path("topicName") String topicName);

    @POST("projects/{projectName}/topics/{topicName}/connectors/{connectorType}")
    Call<CreateConnectorResult> createConnector(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                                @Path("connectorType") String connectorType,
                                                @Body CreateConnectorRequest request);

    @GET("projects/{projectName}/topics/{topicName}/connectors/{connectorId}")
    Call<GetConnectorResult> getConnector(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                          @Path("connectorId") String connectorId);

    @POST("projects/{projectName}/topics/{topicName}/connectors/{connectorId}")
    Call<UpdateConnectorResult> updateConnector(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                                @Path("connectorId") String connectorId, @Body UpdateConnectorRequest request);

    @DELETE("projects/{projectName}/topics/{topicName}/connectors/{connectorId}")
    Call<DeleteConnectorResult> deleteConnector(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                                @Path("connectorId") String connectorId);

    @GET("projects/{projectName}/topics/{topicName}/connectors/{connectorId}?donetime")
    Call<GetConnectorDoneTimeResult> getConnectorDoneTime(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                                          @Path("connectorId") String connectorId);

    @POST("projects/{projectName}/topics/{topicName}/connectors/{connectorId}")
    Call<ReloadConnectorResult> reloadConnector(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                                @Path("connectorId") String connectorId, @Body ReloadConnectorRequest request);

    @POST("projects/{projectName}/topics/{topicName}/connectors/{connectorId}")
    Call<UpdateConnectorStateResult> updateConnectorState(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                                          @Path("connectorId") String connectorId, @Body UpdateConnectorStateRequest request);

    @POST("projects/{projectName}/topics/{topicName}/connectors/{connectorId}")
    Call<UpdateConnectorOffsetResult> updateConnectorOffset(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                                            @Path("connectorId") String connectorId, @Body UpdateConnectorOffsetRequest request);

    @POST("projects/{projectName}/topics/{topicName}/connectors/{connectorId}")
    Call<GetConnectorShardStatusResult> getConnectorShardStatus(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                                                @Path("connectorId") String connectorId, @Body GetConnectorShardStatusRequest request);

    @POST("projects/{projectName}/topics/{topicName}/connectors/{connectorId}")
    Call<ConnectorShardStatusEntry> getConnectorShardStatusByShard(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                                                   @Path("connectorId") String connectorId, @Body GetConnectorShardStatusRequest request);

    @POST("projects/{projectName}/topics/{topicName}/connectors/{connectorId}")
    Call<AppendConnectorFieldResult> appendConnectorField(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                                          @Path("connectorId") String connectorId, @Body AppendConnectorFieldRequest request);

    @POST("projects/{projectName}/topics/{topicName}/subscriptions")
    Call<CreateSubscriptionResult> createSubscription(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                                      @Body CreateSubscriptionRequest request);

    @GET("projects/{projectName}/topics/{topicName}/subscriptions/{subId}")
    Call<GetSubscriptionResult> getSubscription(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                                @Path("subId") String subId);

    @DELETE("projects/{projectName}/topics/{topicName}/subscriptions/{subId}")
    Call<DeleteSubscriptionResult> deleteSubscription(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                                      @Path("subId") String subId);

    @POST("projects/{projectName}/topics/{topicName}/subscriptions")
    Call<ListSubscriptionResult> listSubscription(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                                  @Body ListSubscriptionRequest request);

    @POST("projects/{projectName}/topics/{topicName}/subscriptions")
    Call<ListSubscriptionWithTokenResult> listSubscription(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                                           @Body ListSubscriptionWithTokenRequest request);

    @PUT("projects/{projectName}/topics/{topicName}/subscriptions/{subId}")
    Call<UpdateSubscriptionResult> updateSubscription(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                                      @Path("subId") String subId, @Body UpdateSubscriptionRequest request);

    @PUT("projects/{projectName}/topics/{topicName}/subscriptions/{subId}")
    Call<UpdateSubscriptionStateResult> updateSubscriptionState(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                                                @Path("subId") String subId, @Body UpdateSubscriptionRequest request);

    @POST("projects/{projectName}/topics/{topicName}/subscriptions/{subId}/offsets")
    Call<OpenSubscriptionSessionResult> openSubscriptionSession(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                                                @Path("subId") String subId, @Body OpenSubscriptionSessionRequest request);

    @POST("projects/{projectName}/topics/{topicName}/subscriptions/{subId}/offsets")
    Call<GetSubscriptionOffsetResult> getSubscriptionOffset(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                                            @Path("subId") String subId, @Body GetSubscriptionOffsetRequest request);

    @PUT("projects/{projectName}/topics/{topicName}/subscriptions/{subId}/offsets")
    Call<CommitSubscriptionOffsetResult> commitSubscriptionOffset(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                                                  @Path("subId") String subId, @Body CommitSubscriptionOffsetRequest request);

    @PUT("projects/{projectName}/topics/{topicName}/subscriptions/{subId}/offsets")
    Call<ResetSubscriptionOffsetResult> resetSubscriptionOffset(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                                                @Path("subId") String subId, @Body ResetSubscriptionOffsetRequest request);

    @POST("projects/{projectName}/topics/{topicName}/subscriptions/{consumerGroup}")
    Call<HeartbeatResult> heartbeat(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                    @Path("consumerGroup") String consumerGroup, @Body HeartbeatRequest request);

    @POST("projects/{projectName}/topics/{topicName}/subscriptions/{consumerGroup}")
    Call<JoinGroupResult> joinGroup(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                    @Path("consumerGroup") String consumerGroup, @Body JoinGroupRequest request);

    @POST("projects/{projectName}/topics/{topicName}/subscriptions/{consumerGroup}")
    Call<SyncGroupResult> syncGroup(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                    @Path("consumerGroup") String consumerGroup, @Body SyncGroupRequest request);

    @POST("projects/{projectName}/topics/{topicName}/subscriptions/{consumerGroup}")
    Call<LeaveGroupResult> leaveGroup(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                      @Path("consumerGroup") String consumerGroup, @Body LeaveGroupRequest request);

    @POST("projects/{projectName}/topics/{topicName}/alarms")
    Call<CreateAlarmRuleResult> createAlarmRule(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                                @Body CreateAlarmRuleRequest request);

    @PUT("projects/{projectName}/topics/{topicName}/alarms/{alarmId}")
    Call<UpdateAlarmRuleResult> updateAlarmRule(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                                @Path("alarmId") String alarmId, @Body UpdateAlarmRuleRequest request);

    @GET("projects/{projectName}/topics/{topicName}/alarms/{alarmId}")
    Call<GetAlarmRuleResult> getAlarmRule(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                          @Path("alarmId") String alarmId);

    @DELETE("projects/{projectName}/topics/{topicName}/alarms/{alarmId}")
    Call<DeleteAlarmRuleResult> deleteAlarmRule(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                                @Path("alarmId") String alarmId);

    @POST("projects/{projectName}/topics/{topicName}/alarms")
    Call<ListAlarmRuleResult> listAlarmRule(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                            @Body ListAlarmRuleRequest request);
    @POST("projects/{projectName}/topics/{topicName}")
    Call<ListMetaLogResult> listMetaLog(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                        @Body ListMetaLogRequest request);
    @POST("projects/{projectName}/topics/{topicName}")
    Call<ListTopicSchemaResult> listTopicSchema(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                                @Body ListTopicSchemaRequest request);

    @POST("projects/{projectName}/topics/{topicName}")
    Call<GetTopicSchemaResult> getTopicSchema(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                                @Body GetTopicSchemaRequest request);

    @POST("projects/{projectName}/topics/{topicName}")
    Call<RegisterTopicSchemaResult> registerTopicSchema(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                              @Body RegisterTopicSchemaRequest request);

    @POST("projects/{projectName}/topics/{topicName}")
    Call<DeleteTopicSchemaResult> deleteTopicSchema(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                                    @Body DeleteTopicSchemaRequest request);

    @GET("projects/{projectName}/groups")
    Call<ListKafkaGroupResult> listKafkaGroup(@Path("projectName") String projectName);

    @POST("projects/{projectName}/groups/{groupName}")
    Call<CreateKafkaGroupResult> createKafkaGroup(@Path("projectName") String projectName,
                                                  @Path("groupName") String groupName,
                                                  @Body CreateKafkaGroupRequest request);

    @PUT("projects/{projectName}/groups/{groupName}")
    Call<UpdateKafkaGroupResult> updateKafkaGroup(@Path("projectName") String projectName,
                                                  @Path("groupName") String groupName,
                                                  @Body UpdateKafkaGroupRequest request);

    @GET("projects/{projectName}/groups/{groupName}")
    Call<GetKafkaGroupResult> getKafkaGroup(@Path("projectName") String projectName,
                                            @Path("groupName") String groupName);

    @DELETE("projects/{projectName}/groups/{groupName}")
    Call<DeleteKafkaGroupResult> deleteKafkaGroup(@Path("projectName") String projectName,
                                                  @Path("groupName") String groupName);

    @POST("projects/{projectName}/groups/{groupName}")
    Call<ListSubscriptionByKafkaGroupResult> listSubscriptionByKafkaGroup(@Path("projectName") String projectName,
                                                                          @Path("groupName") String groupName,
                                                                          @Body ListSubscriptionByKafkaGroupRequest request);

    @POST("projects/{projectName}/groups/{groupName}")
    Call<UpdateTopicsForKafkaGroupResult> updateTopicsForKafkaGroup(@Path("projectName") String projectName,
                                                                    @Path("groupName") String groupName,
                                                                    @Body UpdateTopicsForKafkaGroupRequest request);

    @POST("projects/{projectName}/topics/{topicName}")
    Call<GetTopicMetricResult> getTopicMetric(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                              @Body GetTopicMetricRequest request);

    @POST("projects/{projectName}/topics/{topicName}")
    Call<GetTokenResult> getWriteToken(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                       @Body GetTokenRequest request);

    @POST("projects/{projectName}/topics/{topicName}/subscriptions/{subId}")
    Call<GetTokenResult> getReadToken(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                      @Path("subId") String subId, @Body GetTokenRequest request);

    @POST("projects/{projectName}/topics/{topicName}/shards/{shardId}")
    Call<GetCursorDetailResult> getCursor(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                          @Path("shardId") String shardId,
                                          @Body GetCursorRequest request, @HeaderMap Map<String, String> headers);

    @POST("projects/{projectName}/topics/{topicName}/shards/{shardId}")
    @Headers(DatahubConstant.X_DATAHUB_REQUEST_ACTION + ":sub")
    Call<GetRecordsResultPB> getPBRecords(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                          @Path("shardId") String shardId, @Body GetRecordsRequestPB request, @HeaderMap Map<String, String> headers);

    @POST("projects/{projectName}/topics/{topicName}/shards/{shardId}")
    @Headers(DatahubConstant.X_DATAHUB_REQUEST_ACTION + ":sub")
    Call<GetBatchRecordsResultPB> getBatchRecords(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                                  @Path("shardId") String shardId, @Body GetBatchRecordsRequestPB request, @HeaderMap Map<String, String> headers);

    @POST("projects/{projectName}/topics/{topicName}/shards/{shardId}")
    @Headers(DatahubConstant.X_DATAHUB_REQUEST_ACTION + ":pub")
    Call<PutRecordsByShardResult> putPbRecordsByShard(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                                      @Path("shardId") String shardId, @Body PutRecordsRequestPB request, @HeaderMap Map<String, String> headers);

    @POST("projects/{projectName}/topics/{topicName}/shards/{shardId}")
    @Headers(DatahubConstant.X_DATAHUB_REQUEST_ACTION + ":pub")
    Call<PutRecordsByShardResult> putBatchRecordsByShard(@Path("projectName") String projectName, @Path("topicName") String topicName,
                                                         @Path("shardId") String shardId, @Body PutBatchRecordsRequestPB request, @HeaderMap Map<String, String> headers);

}
