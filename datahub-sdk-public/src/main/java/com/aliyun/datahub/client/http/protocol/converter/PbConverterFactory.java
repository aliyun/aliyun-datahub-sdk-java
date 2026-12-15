package com.aliyun.datahub.client.http.protocol.converter;

import com.aliyun.datahub.client.model.BaseProtobufModel;
import com.google.protobuf.Message;
import okhttp3.MediaType;
import okhttp3.RequestBody;
import okhttp3.ResponseBody;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import retrofit2.Converter;

import java.io.IOException;
import java.lang.reflect.Method;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public abstract class PbConverterFactory {
    public final static String PB_MAGIC = "DHUB";

    public static Converter<?, RequestBody> requestConverter() {
        return new PbRequestConverter<>();
    }

    public static Converter<ResponseBody, ?> responseConverter(Class<? extends BaseProtobufModel> cls) {
        return new PbResonseConverter<>(cls);
    }

    private static class PbRequestConverter<T extends BaseProtobufModel> implements Converter<T, RequestBody> {
        @Nullable
        @Override
        public RequestBody convert(T value) throws IOException {
            MediaType mediaType = MediaType.get(value.getContentType());
            MessageOutputStream buffer = new MessageOutputStream(true);
            Message message = value.getMessage();
            buffer.writeInt(message.getSerializedSize());
            message.writeTo(buffer);
            return RequestBody.create(buffer.toByteArray(), mediaType);
        }
    }

    private static class PbResonseConverter<T extends BaseProtobufModel> implements Converter<ResponseBody, T> {
        private final static Map<Class<?>, Method> METHOD_CACHE = new ConcurrentHashMap<>();

        private final Class<T> cls;
        public PbResonseConverter(Class<T> cls) {
            this.cls = cls;
        }

        @Nullable
        @Override
        public T convert(@NotNull ResponseBody value) throws IOException {
            try {
                MessageInputStream buffer = new MessageInputStream(value.byteStream(), true);
                Message.Builder builder = (Message.Builder) getNewBuilder(cls).invoke(cls);
                Message message = builder.mergeFrom(buffer).build();
                T model = cls.newInstance();
                model.setMessage(message);
                return model;
            } catch (Exception e) {
                throw new RuntimeException(e.getMessage());
            } finally {
                value.close();
            }
        }

        private Method getNewBuilder(Class<T> aClass) throws NoSuchMethodException {
            Method builder = METHOD_CACHE.get(aClass);
            if (builder == null) {
                builder = aClass.getMethod("newBuilder");
                METHOD_CACHE.put(aClass, builder);
            }
            return builder;
        }
    }
}
