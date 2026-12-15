package com.aliyun.datahub.client.impl;

import com.aliyun.datahub.client.DatahubClient;
import com.aliyun.datahub.client.common.DatahubConfig;
import com.aliyun.datahub.client.exception.DatahubClientException;
import com.aliyun.datahub.client.exception.InvalidParameterException;
import com.aliyun.datahub.client.http.HttpConfig;
import com.aliyun.datahub.client.impl.schemaregistry.SchemaRegistryFactory;
import com.aliyun.datahub.client.model.CompressType;

public class AbstractClientBuilder {
    private String userAgent;
    private DatahubConfig datahubConfig;
    private HttpConfig httpConfig;
    private SchemaRegistryFactory schemaRegistryFactory;

    protected AbstractClientBuilder() {
    }

    public static AbstractClientBuilder newBuilder() {
        return new AbstractClientBuilder();
    }

    public DatahubConfig getDatahubConfig() {
        return datahubConfig;
    }

    public AbstractClientBuilder setDatahubConfig(DatahubConfig datahubConfig) {
        this.datahubConfig = datahubConfig;
        return this;
    }

    public HttpConfig getHttpConfig() {
        return httpConfig;
    }

    public AbstractClientBuilder setHttpConfig(HttpConfig httpConfig) {
        this.httpConfig = httpConfig;
        return this;
    }

    public String getUserAgent() {
        return userAgent;
    }

    public AbstractClientBuilder setUserAgent(String userAgent) {
        this.userAgent = userAgent;
        return this;
    }

    public SchemaRegistryFactory getSchemaRegistryFactory() {
        return schemaRegistryFactory;
    }

    public AbstractClientBuilder setSchemaRegistryFactory(SchemaRegistryFactory schemaRegistryFactory) {
        this.schemaRegistryFactory = schemaRegistryFactory;
        return this;
    }

    public DatahubClient build() {
        if (datahubConfig == null) {
            throw new InvalidParameterException("DatahubConfig is not set");
        }

        if (httpConfig == null) {
            httpConfig = new HttpConfig();
        }

        // 开启batch后，默认开启压缩，不支持非压缩传输
        if (datahubConfig.getProtocol() == DatahubConfig.Protocol.BATCH &&
                (httpConfig.getCompressType() == null || httpConfig.getCompressType() == CompressType.NONE)) {
            httpConfig.setCompressType(CompressType.LZ4);
        }

        switch (datahubConfig.getProtocol()) {
            case PROTOBUF:
                return new DatahubClientPbImpl(datahubConfig.getEndpoint(),
                        datahubConfig.getAccount(),
                        datahubConfig,
                        httpConfig,
                        userAgent,
                        schemaRegistryFactory);
            case BATCH:
                return new DatahubClientBatchImpl(datahubConfig.getEndpoint(),
                        datahubConfig.getAccount(),
                        datahubConfig,
                        httpConfig,
                        userAgent,
                        schemaRegistryFactory);
            default:
                throw new DatahubClientException("Invalid protocol type: " + datahubConfig.getProtocol());
        }
    }
}
