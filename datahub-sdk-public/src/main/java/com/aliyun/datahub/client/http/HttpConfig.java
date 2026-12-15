package com.aliyun.datahub.client.http;

import com.aliyun.datahub.client.model.CompressType;

import java.util.Map;
import java.util.Objects;

public class HttpConfig {
    private int readTimeout = 30000;
    private int connTimeout = 30000;
    /** Overall timeout of one HTTP attempt (incl. DNS and in-call retries); 0 disables. Total time scales with maxRetryCount. */
    private int callTimeout = 0;
    private int maxRetryCount = 1;
    private int retryIntervalMs = 1000;
    private int pingIntervalMs = 0;

    /**
     * 是否开启Http2.0传输
     */
    private boolean enableH2C = false;
    /**
     * 是否开启request debug，一般json才用
     */
    private boolean debugRequest = false;
    /**
     * 是否开启request trace
     */
    private boolean traceRequest = false;
    /**
     * http传输是否压缩，非data压缩
     */
    private CompressType compressType = CompressType.LZ4;

    private boolean followRedirects = true;
    private boolean retryOnConnectionFailure = true;
    private String proxyUri;
    private String proxyUsername;
    private String proxyPassword;

    private String networkInterface;

    private Map<String, String> userHeader;

    public int getReadTimeout() {
        return readTimeout;
    }

    public HttpConfig setReadTimeout(int readTimeout) {
        this.readTimeout = readTimeout;
        return this;
    }

    public int getConnTimeout() {
        return connTimeout;
    }

    public HttpConfig setConnTimeout(int connTimeout) {
        this.connTimeout = connTimeout;
        return this;
    }

    public int getCallTimeout() {
        return callTimeout;
    }

    public HttpConfig setCallTimeout(int callTimeout) {
        if (callTimeout < 0) {
            throw new IllegalArgumentException("callTimeout must be >= 0: " + callTimeout);
        }
        this.callTimeout = callTimeout;
        return this;
    }

    public int getMaxRetryCount() {
        return maxRetryCount;
    }

    public HttpConfig setMaxRetryCount(int maxRetryCount) {
        this.maxRetryCount = maxRetryCount;
        return this;
    }

    public int getRetryIntervalMs() {
        return retryIntervalMs;
    }

    public HttpConfig setRetryIntervalMs(int retryIntervalMs) {
        this.retryIntervalMs = retryIntervalMs;
        return this;
    }

    public int getPingIntervalMs() {
        return pingIntervalMs;
    }

    public HttpConfig setPingIntervalMs(int pingIntervalMs) {
        this.pingIntervalMs = pingIntervalMs;
        return this;
    }

    public boolean isDebugRequest() {
        return debugRequest;
    }

    public HttpConfig setDebugRequest(boolean debugRequest) {
        this.debugRequest = debugRequest;
        return this;
    }

    public boolean isTraceRequest() {
        return traceRequest;
    }

    public HttpConfig setTraceRequest(boolean traceRequest) {
        this.traceRequest = traceRequest;
        return this;
    }

    public boolean isEnableH2C() {
        return enableH2C;
    }

    public HttpConfig setEnableH2C(boolean enableH2C) {
        this.enableH2C = enableH2C;
        return this;
    }

    public CompressType getCompressType() {
        return compressType;
    }

    public HttpConfig setCompressType(CompressType compressType) {
        this.compressType = compressType;
        return this;
    }

    public boolean isFollowRedirects() {
        return followRedirects;
    }

    public HttpConfig setFollowRedirects(boolean followRedirects) {
        this.followRedirects = followRedirects;
        return this;
    }

    public boolean isRetryOnConnectionFailure() {
        return retryOnConnectionFailure;
    }

    public HttpConfig setRetryOnConnectionFailure(boolean retryOnConnectionFailure) {
        this.retryOnConnectionFailure = retryOnConnectionFailure;
        return this;
    }

    public String getProxyUri() {
        return proxyUri;
    }

    public HttpConfig setProxyUri(String proxyUri) {
        this.proxyUri = proxyUri;
        return this;
    }

    public String getProxyUsername() {
        return proxyUsername;
    }

    public HttpConfig setProxyUsername(String proxyUsername) {
        this.proxyUsername = proxyUsername;
        return this;
    }

    public String getProxyPassword() {
        return proxyPassword;
    }

    public HttpConfig setProxyPassword(String proxyPassword) {
        this.proxyPassword = proxyPassword;
        return this;
    }

    public String getNetworkInterface() {
        return networkInterface;
    }

    public HttpConfig setNetworkInterface(String networkInterface) {
        this.networkInterface = networkInterface;
        return this;
    }

    public Map<String, String> getUserHeader() {
        return userHeader;
    }

    public HttpConfig setUserHeader(Map<String, String> userHeader) {
        this.userHeader = userHeader;
        return this;
    }

    @Override
    public boolean equals(Object o) {
        // only check http parameter, not include maxRetryCount, retryIntervalMs
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        HttpConfig that = (HttpConfig) o;
        return readTimeout == that.readTimeout
                       && connTimeout == that.connTimeout
                       && callTimeout == that.callTimeout
                       && pingIntervalMs == that.pingIntervalMs
                       && enableH2C == that.enableH2C
                       && debugRequest == that.debugRequest
                       && traceRequest == that.traceRequest
                       && compressType == that.compressType
                       && followRedirects == that.followRedirects
                       && retryOnConnectionFailure == that.retryOnConnectionFailure
                       && Objects.equals(proxyUri, that.proxyUri)
                       && Objects.equals(proxyUsername, that.proxyUsername)
                       && Objects.equals(proxyPassword, that.proxyPassword)
                       && Objects.equals(networkInterface, that.networkInterface)
                       && Objects.equals(userHeader, that.userHeader);
    }

    @Override
    public int hashCode() {
        return Objects.hash(readTimeout, connTimeout, callTimeout, pingIntervalMs, enableH2C, debugRequest, traceRequest, compressType, followRedirects, retryOnConnectionFailure, proxyUri, proxyUsername, proxyPassword, networkInterface, userHeader);
    }

    public HttpConfig deepCopy() {
        HttpConfig newConfig = new HttpConfig();
        newConfig.setConnTimeout(this.connTimeout);
        newConfig.setReadTimeout(this.readTimeout);
        newConfig.setCallTimeout(this.callTimeout);
        newConfig.setMaxRetryCount(this.maxRetryCount);
        newConfig.setRetryIntervalMs(this.retryIntervalMs);
        newConfig.setPingIntervalMs(this.pingIntervalMs);
        newConfig.setDebugRequest(this.debugRequest);
        newConfig.setTraceRequest(this.traceRequest);
        newConfig.setEnableH2C(this.enableH2C);
        newConfig.setNetworkInterface(this.networkInterface);
        newConfig.setProxyPassword(this.proxyPassword);
        newConfig.setProxyUri(this.proxyUri);
        newConfig.setProxyUsername(this.proxyUsername);
        newConfig.setCompressType(this.compressType);
        newConfig.setFollowRedirects(this.followRedirects);
        newConfig.setRetryOnConnectionFailure(this.retryOnConnectionFailure);
        newConfig.setUserHeader(this.userHeader);
        return newConfig;
    }
}
