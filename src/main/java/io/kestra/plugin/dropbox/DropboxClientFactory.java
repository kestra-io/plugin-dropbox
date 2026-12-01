package io.kestra.plugin.dropbox;

import java.net.InetSocketAddress;
import java.net.Proxy;
import java.util.concurrent.TimeUnit;

import com.dropbox.core.DbxRequestConfig;
import com.dropbox.core.http.OkHttp3Requestor;
import com.dropbox.core.v2.DbxClientV2;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.runners.RunContext;

import okhttp3.ConnectionPool;
import okhttp3.Credentials;
import okhttp3.OkHttpClient;

public final class DropboxClientFactory {
    private static final String CLIENT_IDENTIFIER = "kestra-io/plugin-dropbox";
    private static final String PROXY_AUTHORIZATION = "Proxy-Authorization";

    private DropboxClientFactory() {
    }

    public static DbxClientV2 create(RunContext runContext, String token, ProxyConfiguration proxy) throws IllegalVariableEvaluationException {
        return new DbxClientV2(requestConfig(runContext, proxy), token);
    }

    static DbxRequestConfig requestConfig(RunContext runContext, ProxyConfiguration proxy) throws IllegalVariableEvaluationException {
        var builder = DbxRequestConfig.newBuilder(CLIENT_IDENTIFIER);
        var client = okHttpClient(runContext, proxy);
        if (client != null) {
            builder.withHttpRequestor(new OkHttp3Requestor(client));
        }
        return builder.build();
    }

    /**
     * @return the proxied client, or {@code null} when no proxy applies.
     */
    static OkHttpClient okHttpClient(RunContext runContext, ProxyConfiguration proxy) throws IllegalVariableEvaluationException {
        if (proxy == null) {
            return null;
        }

        var rType = runContext.render(proxy.getType()).as(Proxy.Type.class).orElse(Proxy.Type.DIRECT);
        var rAddress = runContext.render(proxy.getAddress()).as(String.class).filter(a -> !a.isBlank()).orElse(null);
        if (rType == Proxy.Type.DIRECT) {
            if (rAddress != null) {
                throw new IllegalArgumentException("proxy.type is DIRECT (the default) but proxy.address is set: set proxy.type to HTTP or SOCKS");
            }
            return null;
        }

        var rPort = runContext.render(proxy.getPort()).as(Integer.class).orElse(null);
        if (rAddress == null || rPort == null) {
            throw new IllegalArgumentException("proxy.address and proxy.port are required when proxy is set");
        }

        var rUsername = runContext.render(proxy.getUsername()).as(String.class).orElse(null);
        var rPassword = runContext.render(proxy.getPassword()).as(String.class).orElse(null);
        if ((rUsername == null) != (rPassword == null)) {
            throw new IllegalArgumentException("proxy.username and proxy.password must be set together");
        }
        if (rUsername != null && rType != Proxy.Type.HTTP) {
            throw new IllegalArgumentException("proxy credentials are only supported with type HTTP");
        }

        var builder = OkHttp3Requestor.defaultOkHttpClientBuilder()
            .connectionPool(new ConnectionPool(1, 10, TimeUnit.SECONDS))
            .proxy(new Proxy(rType, InetSocketAddress.createUnresolved(rAddress, rPort)));

        if (rUsername != null) {
            var credentials = Credentials.basic(rUsername, rPassword);
            // A request that already carried credentials was rejected: stop instead of retrying forever.
            builder.proxyAuthenticator((route, response) -> response.request().header(PROXY_AUTHORIZATION) != null
                ? null
                : response.request().newBuilder().header(PROXY_AUTHORIZATION, credentials).build());
        }

        return builder.build();
    }
}
