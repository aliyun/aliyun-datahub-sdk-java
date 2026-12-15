package com.aliyun.datahub.client.http.interceptor;

import okhttp3.Interceptor;
import okhttp3.Response;
import okhttp3.internal.http2.StreamResetException;
import org.jetbrains.annotations.NotNull;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;

public class Http2RetryInterceptor implements Interceptor {
    private static final Logger LOGGER = LoggerFactory.getLogger(Http2RetryInterceptor.class);

    @NotNull
    @Override
    public Response intercept(@NotNull Chain chain) throws IOException {
        // retry once for StreamResetException
        try {
            return chain.proceed(chain.request());
        } catch (StreamResetException e) {
            LOGGER.warn("Stream was reset and do retry. error:{}", e.getMessage());
            return chain.proceed(chain.request());
        }
    }
}
