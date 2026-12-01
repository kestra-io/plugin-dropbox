package io.kestra.plugin.dropbox;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.tasks.Task;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@NoArgsConstructor
@Getter
public abstract class AbstractDropboxTask extends Task {

    @ToString.Exclude
    @Schema(
        title = "Proxy configuration",
        description = """
            Optional proxy used to reach the Dropbox API.
            Set `type` to `HTTP` (or `SOCKS`), plus `address` and `port`. `type` must be set explicitly: it defaults to `DIRECT`, which is rejected when an `address` is given.
            `username` and `password` enable Basic proxy authentication, supported for `HTTP` proxies including HTTPS targets.
            Provide credentials through secrets, e.g. `{{ secret('PROXY_PASSWORD') }}`.
            Without this property (or with `type: DIRECT` and no `address`), the plugin connects to Dropbox directly and ignores JVM proxy settings (`https.proxyHost`, `http.proxyHost`)."""
    )
    @PluginProperty(group = "connection")
    protected ProxyConfiguration proxy;
}
