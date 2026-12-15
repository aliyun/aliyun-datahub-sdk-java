package com.aliyun.datahub.client.auth;

import com.aliyun.auth.credentials.ICredential;
import com.aliyun.auth.credentials.provider.ICredentialProvider;
import com.aliyun.datahub.client.common.DatahubConstant;
import com.aliyun.datahub.client.common.HttpHeaders;
import okhttp3.Request;

public class ICredentialAccount implements Account {

    private ICredentialProvider credentialProvider;

    public ICredentialAccount(ICredentialProvider credentialProvider) {
        this.credentialProvider = credentialProvider;
    }

    @Override
    public void addAuthHeaders(Request.Builder reqBuilder) {
        ICredential iCredential = credentialProvider.getCredentials();
        if (iCredential.securityToken() != null) {
            reqBuilder.addHeader(DatahubConstant.X_DATAHUB_SECURITY_TOKEN, iCredential.securityToken());
        }

        AliyunAuthSigner aliyunAuthSigner = new AliyunAuthSigner(iCredential.accessKeyId(), iCredential.accessKeySecret());
        Request copyRequest = reqBuilder.build();
        reqBuilder.addHeader(HttpHeaders.AUTHORIZATION, aliyunAuthSigner.genAuthSignature(copyRequest));
    }

    // The provider refreshes credentials in place and the held client re-reads them on every
    // request, so the key must stay stable across refreshes: isolate by provider instance only.
    @Override
    public String getPrimaryKey() {
        return String.valueOf(System.identityHashCode(credentialProvider));
    }
}
