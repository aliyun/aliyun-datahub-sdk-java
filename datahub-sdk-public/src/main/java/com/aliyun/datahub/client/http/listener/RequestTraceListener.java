package com.aliyun.datahub.client.http.listener;


import com.aliyun.datahub.client.common.DatahubConstant;
import okhttp3.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.util.List;

public class RequestTraceListener extends EventListener {
    private static final Logger LOGGER = LoggerFactory.getLogger(RequestTraceListener.class);
    private long callStartTs;
    private long callEndTs;
    private long dhsStartTs;
    private long dhsEndTs;
    private long connStartTs;
    private long connEndTs;
    private long requestStartTs;
    private long requestEndTs;
    private long responseStartTs;
    private long responseEndTs;

    private String requestId;
    private String serverTrace;

    private void reset() {
        callStartTs = callEndTs = dhsStartTs = dhsEndTs = connStartTs = connEndTs = requestStartTs = requestEndTs = responseStartTs = responseEndTs = -1;
        requestId = serverTrace = null;
    }

    @Override
    public void callStart(Call call) {
        reset();
        this.callStartTs = System.currentTimeMillis();
    }

    @Override
    public void dnsStart(Call call, String domainName) {
        dhsStartTs = System.currentTimeMillis();
    }

    @Override
    public void dnsEnd(Call call, String domainName, List<InetAddress> inetAddressList) {
        this.dhsEndTs = System.currentTimeMillis();
    }

    @Override
    public void connectStart(Call call, InetSocketAddress inetSocketAddress, Proxy proxy) {
        this.connStartTs = System.currentTimeMillis();
    }

    @Override
    public void connectEnd(Call call, InetSocketAddress inetSocketAddress, Proxy proxy, @Nullable Protocol protocol) {
        this.connEndTs = System.currentTimeMillis();
    }

    @Override
    public void secureConnectEnd(Call call, @Nullable Handshake handshake) {
        this.connEndTs = System.currentTimeMillis();
    }

    @Override
    public void requestHeadersStart(Call call) {
        this.requestStartTs = System.currentTimeMillis();
    }

    @Override
    public void requestHeadersEnd(Call call, Request request) {
        this.requestEndTs = System.currentTimeMillis();
    }

    @Override
    public void requestBodyEnd(Call call, long byteCount) {
        this.requestEndTs = System.currentTimeMillis();
    }

    @Override
    public void responseHeadersStart(Call call) {
        this.responseStartTs = System.currentTimeMillis();
    }

    @Override
    public void responseHeadersEnd(Call call, Response response) {
        requestId = response.header(DatahubConstant.X_DATAHUB_REQUEST_ID);
        serverTrace = response.header(DatahubConstant.X_DATAHUB_SERVER_TRACE);
    }

    @Override
    public void responseBodyEnd(Call call, long byteCount) {
        this.responseEndTs = System.currentTimeMillis();
    }

    @Override
    public void responseFailed(Call call, IOException ioe) {
        super.responseFailed(call, ioe);
    }

    @Override
    public void callEnd(Call call) {
        this.callEndTs = System.currentTimeMillis();
        LOGGER.info("RequestEnd. RequestId:{}, CallStart:{}, DhsStart:{}, DnsEnd:{}, ConnectStart:{}, ConnectEnd:{}, RequestStart:{}, RequestEnd:{}, ResponseStart:{}, ResponseEnd:{}, CallEnd:{}, ServerTrace:{}",
                requestId, callStartTs, dhsStartTs, dhsEndTs, connStartTs, connEndTs, requestStartTs, requestEndTs, responseStartTs, responseEndTs, callEndTs, serverTrace);
    }

    @Override
    public void callFailed(Call call, IOException ioe) {
        this.callEndTs = System.currentTimeMillis();
        LOGGER.info("RequestFail. RequestId:{}, CallStart:{}, DhsStart:{}, DnsEnd:{}, ConnectStart:{}, ConnectEnd:{}, RequestStart:{}, RequestEnd:{}, ResponseStart:{}, ResponseEnd:{}, CallEnd:{}, ServerTrace:{}",
                requestId, callStartTs, dhsStartTs, dhsEndTs, connStartTs, connEndTs, requestStartTs, requestEndTs, responseStartTs, responseEndTs, callEndTs, serverTrace);
    }
}
