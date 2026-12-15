package com.aliyun.datahub.client.example;

import com.aliyun.auth.credentials.provider.EnvironmentVariableCredentialProvider;
import com.aliyun.datahub.client.DatahubClient;
import com.aliyun.datahub.client.DatahubClientBuilder;
import com.aliyun.datahub.client.auth.ICredentialAccount;
import com.aliyun.datahub.client.common.DatahubConfig;

/**
 * 示例公共配置。运行任何示例前，请先填写所需的占位参数，并设置 DataHub AK 环境变量。
 *
 * 常见异常（均为 RuntimeException）：
 * - InvalidParameterException：参数错误，请检查参数
 * - AuthorizationFailureException：AK 错误或无权限
 * - ResourceNotFoundException：project/topic/subscription 等资源不存在
 * - ResourceAlreadyExistException：资源已存在
 * - LimitExceededException：触发限流，可退避重试
 * - ShardSealedException：shard 已 CLOSED（写入时）或数据已读完（读取时）
 * - SeekOutOfRangeException：cursor 对应的数据已过期
 */
public class ExampleConfig {
    public static final String ENDPOINT = "<your-datahub-endpoint>";

    // 仅用于 Connector 访问 ODPS 的配置
    public static final String ACCESS_ID = "<your-access-id>";
    public static final String ACCESS_KEY = "<your-access-key>";

    public static final String PROJECT = "<your-project>";
    public static final String TUPLE_TOPIC = "<your-tuple-topic>";
    public static final String BLOB_TOPIC = "<your-blob-topic>";

    public static final int SHARD_COUNT = 4;
    // 数据生命周期，单位：天
    public static final int LIFE_CYCLE = 3;

    // 点位消费示例使用的订阅ID，可先运行 SubscriptionExample 创建
    public static final String SUB_ID = "<your-subscription-id>";

    // Connector 示例使用的 MaxCompute(ODPS) 配置
    public static final String ODPS_ENDPOINT = "<your-odps-endpoint>";
    public static final String ODPS_TUNNEL_ENDPOINT = "<your-odps-tunnel-endpoint>";
    public static final String ODPS_PROJECT = "<your-odps-project>";
    public static final String ODPS_TABLE = "<your-odps-table>";

    public static DatahubClient newClient() {
        return DatahubClientBuilder.newBuilder()
                .setDatahubConfig(new DatahubConfig(ENDPOINT,
                        new ICredentialAccount(EnvironmentVariableCredentialProvider.create())))
                .build();
    }
}
