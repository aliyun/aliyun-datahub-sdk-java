package com.aliyun.datahub.client.auth;

import okhttp3.Request;

/**
 * Used to specify user access information, and now only support {@link AliyunAccount}
 */
public interface Account {
    void addAuthHeaders(Request.Builder reqBuilder);

    /**
     * Identity used to key shared clients and caches. Implementations must return a value that
     * differs whenever the credentials used to sign requests differ, and stays stable while the
     * account keeps signing with the same credentials. It must not expose a plaintext secret.
     */
    String getPrimaryKey();
}
