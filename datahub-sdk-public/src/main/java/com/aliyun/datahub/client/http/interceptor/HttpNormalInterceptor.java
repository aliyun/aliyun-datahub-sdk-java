package com.aliyun.datahub.client.http.interceptor;

import com.aliyun.datahub.client.common.DatahubConstant;
import com.aliyun.datahub.client.common.DateFormat;
import com.aliyun.datahub.client.common.HttpHeaders;
import com.aliyun.datahub.client.exception.DatahubClientException;
import com.aliyun.datahub.client.util.ClientUtils;
import com.aliyun.datahub.client.util.JsonUtils;
import com.fasterxml.jackson.annotation.JsonProperty;
import okhttp3.*;
import org.jetbrains.annotations.NotNull;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Date;
import java.util.Map;
import java.util.Set;

import static com.aliyun.datahub.client.http.common.Constants.CONTENT_JSON;

public class HttpNormalInterceptor implements Interceptor {
    private final static Logger LOGGER = LoggerFactory.getLogger(HttpNormalInterceptor.class);
    private String userAgent;
    private final Map<String, String> internalHeaders;
    private String traceIdPrefix;

    public HttpNormalInterceptor(String userAgent, Map<String, String> internalHeaders) {
        initUserAgent(userAgent);
        this.internalHeaders = internalHeaders;
    }

    private void initUserAgent(String userAgent) {
        String clientId = ClientUtils.getClientId();
        if (clientId != null) {
            this.userAgent = (userAgent == null ? clientId : clientId + "#" + userAgent);
        } else if (userAgent != null) {
            this.userAgent = userAgent;
        }
        this.traceIdPrefix = this.userAgent == null ? "00000000" : String.format("%08x", this.userAgent.hashCode());
    }

    @NotNull
    @Override
    public Response intercept(@NotNull Chain chain) throws IOException {
        String clientTraceId = ClientUtils.genClientTraceId(this.traceIdPrefix);
        Request request = addHttpHeaders(clientTraceId, chain.request());

        try {
            Response response = chain.proceed(request);
            String requestId = response.header(DatahubConstant.X_DATAHUB_REQUEST_ID);
            if (requestId == null) {
                LOGGER.warn("requestId is null");
            }
            int status = response.code();
            if (status >= 400) {
                DatahubResponseError error = new DatahubResponseError();
                String contentType = response.header(HttpHeaders.CONTENT_TYPE.toLowerCase());
                ResponseBody body = response.body();
                if (body != null) {
                    if (CONTENT_JSON.equalsIgnoreCase(contentType)) {
                        String bodyStr = body.string();
                        error = JsonUtils.fromJson(bodyStr, DatahubResponseError.class);
                    } else {
                        error = new DatahubResponseError();
                        error.setMessage(body.string());
                    }
                }
                throw new DatahubClientException(status,
                        requestId,
                        clientTraceId,
                        error == null ? "" : error.getCode(),
                        error == null ? "" : error.getMessage(),
                        error == null ? "" : error.getDetail());
            }
            return response;
        } catch (IOException e) {
            String exCode = ClientUtils.extractExceptionCode(e);
            throw new DatahubClientException(DatahubConstant.DEFAULT_CLIENT_ERROR_STATUS,
                    null, clientTraceId,
                    null, exCode + "," + e.getMessage() + ", url: " + request.url(),
                    e);
        }
    }

    private Request addHttpHeaders(String clientTraceId, Request request) {
        Request.Builder reqBuilder = addEssentialHeaders(clientTraceId, request);
        return reqBuilder.build();
    }

    private Request.Builder addEssentialHeaders(String clientTraceId, Request request) {
        Request.Builder reqBuilder = request.newBuilder();

        Set<String> headerNames = request.headers().names();
        // add x-datahub-client-version
        if (!headerNames.contains(DatahubConstant.X_DATAHUB_CLIENT_VERSION)) {
            reqBuilder.addHeader(DatahubConstant.X_DATAHUB_CLIENT_VERSION, DatahubConstant.DATAHUB_CLIENT_VERSION_1);
        }
        // add Date
        if (!headerNames.contains(HttpHeaders.DATE)) {
            reqBuilder.addHeader(HttpHeaders.DATE, DateFormat.getDateTimeFormat().format(new Date()));
        }

        // add x-datahub-source-ip
        String ipAddress = ClientUtils.getIpAddress();
        if (ipAddress != null) {
            reqBuilder.addHeader(DatahubConstant.X_DATAHUB_SOURCE_IP, ipAddress);
        }

        // add User-Agent
        if (this.userAgent != null) {
            reqBuilder.addHeader(HttpHeaders.USER_AGENT, userAgent);
        }

        // add Content-Type
        if (request.body() != null) {
            MediaType contentType = request.body().contentType();
            if (contentType != null) {
                reqBuilder.addHeader(HttpHeaders.CONTENT_TYPE, contentType.toString());
            }
        }

        // add internal headers
        if (internalHeaders != null) {
            for (Map.Entry<String, String> entry : internalHeaders.entrySet()) {
                if (!headerNames.contains(entry.getKey())) {
                    reqBuilder.addHeader(entry.getKey(), entry.getValue());
                }
            }
        }
        reqBuilder.header(DatahubConstant.X_CLIENT_TRACE_ID, clientTraceId);
        return reqBuilder;
    }

    private static class DatahubResponseError {
        @JsonProperty("RequestId")
        private String requestId;

        @JsonProperty("ErrorCode")
        private String code;

        @JsonProperty("ErrorMessage")
        private String message;

        @JsonProperty("ErrorDetail")
        private String detail;

        public String getRequestId() {
            return requestId;
        }

        public void setRequestId(String requestId) {
            this.requestId = requestId;
        }

        public String getCode() {
            return code;
        }

        public void setCode(String code) {
            this.code = code;
        }

        public String getMessage() {
            return message;
        }

        public void setMessage(String message) {
            this.message = message;
        }

        public String getDetail() {
            return detail;
        }

        public void setDetail(String detail) {
            this.detail = detail;
        }
    }
}
