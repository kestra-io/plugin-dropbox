package io.kestra.plugin.dropbox;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Proxy;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.ThrowingConsumer;

import com.dropbox.core.http.OkHttp3Requestor;
import com.sun.net.httpserver.HttpServer;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;

import jakarta.inject.Inject;
import okhttp3.Credentials;
import okhttp3.OkHttpClient;
import okhttp3.Request;

@KestraTest
class DropboxClientFactoryTest {
    private static final String USER = "proxy-user";
    private static final String PASSWORD = "proxy-pass";
    private static final String EXPECTED = Credentials.basic(USER, PASSWORD);

    @Inject
    private RunContextFactory runContextFactory;

    private ProxyConfiguration proxy(int port, String user, String password) {
        return ProxyConfiguration.builder()
            .type(Property.ofValue(Proxy.Type.HTTP))
            .address(Property.ofValue("127.0.0.1"))
            .port(Property.ofValue(port))
            .username(user == null ? null : Property.ofValue(user))
            .password(password == null ? null : Property.ofValue(password))
            .build();
    }

    private OkHttpClient client(ProxyConfiguration proxy) throws Exception {
        return DropboxClientFactory.okHttpClient(runContextFactory.of(), proxy);
    }

    private HttpServer startHttpProxy(CopyOnWriteArrayList<String> receivedAuth, CopyOnWriteArrayList<Integer> statuses) throws IOException {
        var server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/", exchange -> {
            var auth = exchange.getRequestHeaders().getFirst("Proxy-Authorization");
            receivedAuth.add(String.valueOf(auth));
            var ok = EXPECTED.equals(auth);
            statuses.add(ok ? 200 : 407);
            if (!ok) {
                exchange.getResponseHeaders().add("Proxy-Authenticate", "Basic realm=\"test\"");
            }
            var body = (ok ? "proxied" : "denied").getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(ok ? 200 : 407, body.length);
            try (var os = exchange.getResponseBody()) {
                os.write(body);
            }
        });
        server.start();
        return server;
    }

    @Test
    void shouldAuthenticateAgainstHttpProxyOnPlainTarget() throws Exception {
        var auth = new CopyOnWriteArrayList<String>();
        var statuses = new CopyOnWriteArrayList<Integer>();
        var server = startHttpProxy(auth, statuses);
        try {
            var client = client(proxy(server.getAddress().getPort(), USER, PASSWORD));
            try (var response = client.newCall(new Request.Builder().url("http://target.invalid/ping").build()).execute()) {
                assertThat(response.code(), is(200));
                assertThat(response.body().string(), is("proxied"));
            }
            assertThat(auth.getLast(), is(EXPECTED));
            assertThat(statuses.getFirst(), is(407));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void shouldNotLoopOnWrongCredentials() throws Exception {
        var auth = new CopyOnWriteArrayList<String>();
        var statuses = new CopyOnWriteArrayList<Integer>();
        var server = startHttpProxy(auth, statuses);
        try {
            var client = client(proxy(server.getAddress().getPort(), USER, "wrong"));
            try (var response = client.newCall(new Request.Builder().url("http://target.invalid/ping").build()).execute()) {
                assertThat(response.code(), is(407));
            }
            assertThat(statuses.size(), is(2));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void shouldNotSendCredentialsWhenNoneConfigured() throws Exception {
        var auth = new CopyOnWriteArrayList<String>();
        var statuses = new CopyOnWriteArrayList<Integer>();
        var server = startHttpProxy(auth, statuses);
        try {
            var client = client(proxy(server.getAddress().getPort(), null, null));
            try (var response = client.newCall(new Request.Builder().url("http://target.invalid/ping").build()).execute()) {
                assertThat(response.code(), is(407));
            }
            assertThat(auth, is(List.of("null")));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void shouldAuthenticateConnectTunnelForHttpsTarget() throws Throwable {
        var connectLines = new CopyOnWriteArrayList<String>();
        var connectAuth = new CopyOnWriteArrayList<String>();
        withConnectProxy(PASSWORD, connectLines, connectAuth, client -> {
            assertThrows(IOException.class, () -> client.newCall(new Request.Builder().url("https://api.dropboxapi.com/2/ping").build()).execute().close());
            assertThat(connectLines.getLast(), is("CONNECT api.dropboxapi.com:443 HTTP/1.1"));
            assertThat(connectAuth.getLast(), is(EXPECTED));
        });
    }

    @Test
    void shouldFailConnectTunnelOnWrongCredentials() throws Throwable {
        var connectLines = new CopyOnWriteArrayList<String>();
        var connectAuth = new CopyOnWriteArrayList<String>();
        withConnectProxy("wrong", connectLines, connectAuth, client -> {
            var e = assertThrows(IOException.class, () -> client.newCall(new Request.Builder().url("https://api.dropboxapi.com/2/ping").build()).execute().close());
            assertThat(e.getMessage(), containsString("Failed to authenticate with proxy"));
            assertThat(connectAuth.stream().filter(Credentials.basic(USER, "wrong")::equals).count(), is(1L));
            assertThat(connectAuth.stream().filter(EXPECTED::equals).count(), is(0L));
        });
    }

    private void withConnectProxy(String password, CopyOnWriteArrayList<String> connectLines, CopyOnWriteArrayList<String> connectAuth, ThrowingConsumer<OkHttpClient> action) throws Throwable {
        try (var serverSocket = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
            var acceptor = new Thread(() -> {
                try {
                    while (!serverSocket.isClosed()) {
                        try (var socket = serverSocket.accept()) {
                            var in = socket.getInputStream();
                            var out = socket.getOutputStream();
                            while (true) {
                                var requestLine = readLine(in);
                                if (requestLine == null) {
                                    break;
                                }
                                String header;
                                String authHeader = null;
                                while ((header = readLine(in)) != null && !header.isEmpty()) {
                                    if (header.regionMatches(true, 0, "Proxy-Authorization:", 0, 20)) {
                                        authHeader = header.substring(20).trim();
                                    }
                                }
                                connectLines.add(requestLine);
                                connectAuth.add(String.valueOf(authHeader));
                                if (EXPECTED.equals(authHeader)) {
                                    // Close right after the authenticated CONNECT: the TLS handshake is expected to fail.
                                    out.write("HTTP/1.1 200 Connection established\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
                                    out.flush();
                                    break;
                                }
                                out.write(("HTTP/1.1 407 Proxy Authentication Required\r\nProxy-Authenticate: Basic realm=\"test\"\r\nContent-Length: 0\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
                                out.flush();
                            }
                        }
                    }
                } catch (IOException ignored) {
                    // socket closed at the end of the test
                }
            });
            acceptor.setDaemon(true);
            acceptor.start();

            var client = client(proxy(serverSocket.getLocalPort(), USER, password));
            action.accept(client);
        }
    }

    private static String readLine(InputStream in) throws IOException {
        var sb = new StringBuilder();
        int b;
        while ((b = in.read()) != -1) {
            if (b == '\n') {
                return sb.toString().stripTrailing();
            }
            sb.append((char) b);
        }
        return sb.isEmpty() ? null : sb.toString();
    }

    @Test
    void shouldKeepDefaultRequestorWithoutProxy() throws Exception {
        var config = DropboxClientFactory.requestConfig(runContextFactory.of(), null);
        assertThat(config.getHttpRequestor(), not(instanceOf(OkHttp3Requestor.class)));
        assertThat(client(null), is(nullValue()));
    }

    @Test
    void shouldTreatDirectTypeAsNoProxy() throws Exception {
        var direct = ProxyConfiguration.builder().type(Property.ofValue(Proxy.Type.DIRECT)).build();
        assertThat(client(direct), is(nullValue()));
    }

    @Test
    void shouldUseOkHttpRequestorWithProxy() throws Exception {
        var config = DropboxClientFactory.requestConfig(runContextFactory.of(), proxy(3128, USER, PASSWORD));
        assertThat(config.getHttpRequestor(), instanceOf(OkHttp3Requestor.class));
        assertThat(client(proxy(3128, null, null)), is(notNullValue()));
    }

    @Test
    void shouldRejectAddressWithNullType() {
        var nullType = ProxyConfiguration.builder()
            .type(null)
            .address(Property.ofValue("proxy.internal"))
            .port(Property.ofValue(3128))
            .build();
        var e = assertThrows(IllegalArgumentException.class, () -> client(nullType));
        assertThat(e.getMessage(), containsString("proxy.type is DIRECT"));
    }

    @Test
    void shouldRejectAddressWithDefaultDirectType() {
        var noType = ProxyConfiguration.builder()
            .address(Property.ofValue("proxy.internal"))
            .port(Property.ofValue(3128))
            .build();
        var e = assertThrows(IllegalArgumentException.class, () -> client(noType));
        assertThat(e.getMessage(), containsString("proxy.type is DIRECT"));
    }

    @Test
    void shouldRejectInvalidProxyConfigurations() {
        var missingPort = ProxyConfiguration.builder()
            .type(Property.ofValue(Proxy.Type.HTTP))
            .address(Property.ofValue("127.0.0.1"))
            .build();
        var e = assertThrows(IllegalArgumentException.class, () -> client(missingPort));
        assertThat(e.getMessage(), containsString("proxy.address and proxy.port are required"));

        assertThrows(IllegalArgumentException.class, () -> client(proxy(3128, USER, null)));
        assertThrows(IllegalArgumentException.class, () -> client(proxy(3128, null, PASSWORD)));

        var socks = ProxyConfiguration.builder()
            .type(Property.ofValue(Proxy.Type.SOCKS))
            .address(Property.ofValue("127.0.0.1"))
            .port(Property.ofValue(1080))
            .username(Property.ofValue(USER))
            .password(Property.ofValue(PASSWORD))
            .build();
        e = assertThrows(IllegalArgumentException.class, () -> client(socks));
        assertThat(e.getMessage(), containsString("only supported with type HTTP"));
    }
}
