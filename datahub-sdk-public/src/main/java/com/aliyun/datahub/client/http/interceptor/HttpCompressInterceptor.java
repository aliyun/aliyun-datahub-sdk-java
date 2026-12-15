package com.aliyun.datahub.client.http.interceptor;

import com.aliyun.datahub.client.common.DatahubConstant;
import com.aliyun.datahub.client.common.HttpHeaders;
import com.aliyun.datahub.client.impl.compress.Compressor;
import com.aliyun.datahub.client.impl.compress.CompressorFactory;
import com.aliyun.datahub.client.model.CompressType;
import okhttp3.*;
import okio.Buffer;
import org.jetbrains.annotations.NotNull;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;

public class HttpCompressInterceptor implements Interceptor {
    private final CompressType compressType;
    private final Compressor compressor;

    public HttpCompressInterceptor(CompressType compressType) {
        this.compressType = compressType == null ? CompressType.NONE : compressType;
        this.compressor = CompressorFactory.getCompressor(this.compressType);
    }

    @NotNull
    @Override
    public Response intercept(@NotNull Chain chain) throws IOException {
        Response response = chain.proceed(compressRequest(chain.request()));
        return decompressResponse(response);
    }

    private Request compressRequest(Request request) throws IOException {
        if (request.body() == null
                    || request.header(HttpHeaders.CONTENT_ENCODING) != null
                    || compressor == null) {
            return request;
        }

        CompressResult result = compress(compressor, request);
        return request.newBuilder()
                       .header(HttpHeaders.CONTENT_ENCODING, compressType.getName())
                       .header(HttpHeaders.ACCEPT_ENCODING, compressType.getName())
                       .header(DatahubConstant.X_DATAHUB_CONTENT_RAW_SIZE, String.valueOf(result.rawSize))
                       .method(request.method(), result.compressedBody)
                       .build();
    }

    private CompressResult compress(Compressor compressor, Request request) throws IOException {
        RequestBody body = request.body();
        Buffer buffer = new Buffer();
        assert body != null;
        body.writeTo(buffer);

        long rawSize = buffer.size();
        try (InputStream inputStream = buffer.inputStream();
             ByteArrayOutputStream outputStream = new ByteArrayOutputStream()) {
            compressor.compress(inputStream, outputStream);
            return new CompressResult(
                    rawSize, RequestBody.create(outputStream.toByteArray(), body.contentType())
            );
        }
    }

    private Response decompressResponse(Response response) throws IOException {
        if (response.body() == null
                    || response.header(HttpHeaders.CONTENT_ENCODING) == null
                    || compressor == null) {
            return response;
        }

        ResponseBody decompressBody = decompress(compressor, response);
        return response.newBuilder()
                       .removeHeader(HttpHeaders.CONTENT_ENCODING)
                       .body(decompressBody)
                       .build();
    }

    private ResponseBody decompress(Compressor compressor, Response response) throws IOException {
        String rawSizeStr = response.header(DatahubConstant.X_DATAHUB_CONTENT_RAW_SIZE);
        if (rawSizeStr == null) {
            return response.body();
        }

        ResponseBody body = response.body();
        assert body != null;

        int rawSize = Integer.parseInt(rawSizeStr);
        try (InputStream inputStream = body.byteStream();
             ByteArrayOutputStream outputStream = new ByteArrayOutputStream(rawSize)) {
            compressor.decompress(inputStream, outputStream, rawSize);
            return ResponseBody.create(outputStream.toByteArray(), body.contentType());
        }
    }

    private static class CompressResult {
        private final long rawSize;
        private final RequestBody compressedBody;
        public CompressResult(long rawSize, RequestBody compressedBody) {
            this.rawSize = rawSize;
            this.compressedBody = compressedBody;
        }
    }
}
