package org.replicadb.manager;

import com.azure.core.credential.AccessToken;
import com.azure.core.credential.TokenRequestContext;
import com.azure.core.http.HttpClient;
import com.azure.core.http.HttpMethod;
import com.azure.core.http.HttpRequest;
import com.azure.core.http.HttpResponse;
import com.azure.core.util.Context;
import com.azure.identity.ManagedIdentityCredential;
import com.azure.identity.ManagedIdentityCredentialBuilder;
import com.sun.net.httpserver.HttpServer;
import io.netty.util.Version;
import org.junit.jupiter.api.Test;

import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Regression tests for GitHub issue #438: ensures Netty artifacts on the classpath
 * share a single consistent version and that azure-identity / azure-core-http-netty
 * can execute HTTP requests and acquire Managed Identity tokens without Netty 4.1/4.2 conflicts.
 */
class AzureIdentityNettyCompatibilityTest {

    @Test
    void allNettyCoreArtifactsShareConsistentVersion() {
        Map<String, Version> versions = Version.identify();
        assertFalse(versions.isEmpty(), "Expected Netty version metadata on classpath");

        Map<String, String> coreVersions = versions.entrySet().stream()
                .filter(entry -> !entry.getKey().startsWith("netty-tcnative"))
                .collect(Collectors.toMap(
                        Map.Entry::getKey,
                        entry -> entry.getValue().artifactVersion()
                ));

        assertTrue(coreVersions.containsKey("netty-handler"), "netty-handler should be present");
        assertTrue(coreVersions.containsKey("netty-resolver"), "netty-resolver should be present");
        assertTrue(coreVersions.containsKey("netty-transport"), "netty-transport should be present");
        assertTrue(coreVersions.containsKey("netty-common"), "netty-common should be present");
        assertTrue(coreVersions.containsKey("netty-buffer"), "netty-buffer should be present");
        assertTrue(coreVersions.containsKey("netty-codec-http"), "netty-codec-http should be present");

        Set<String> distinctVersions = Set.copyOf(coreVersions.values());
        assertEquals(1, distinctVersions.size(),
                "Mixed Netty versions detected on classpath: " + coreVersions);
    }

    @Test
    void nettySslSessionIdContextBuilderClassIsLoadable() throws ClassNotFoundException {
        Class<?> clazz = Class.forName("io.netty.handler.ssl.SessionIdContextBuilder");
        assertNotNull(clazz);
    }

    @Test
    void azureNettyHttpClientExecutesRequestAgainstLocalEndpoint() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/ping", exchange -> {
            byte[] body = "ok".getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "text/plain");
            exchange.sendResponseHeaders(200, body.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(body);
            }
        });
        server.start();
        try {
            String url = "http://127.0.0.1:" + server.getAddress().getPort() + "/ping";
            HttpClient client = HttpClient.createDefault();
            HttpResponse response = client.sendSync(new HttpRequest(HttpMethod.GET, url), Context.NONE);

            assertEquals(200, response.getStatusCode());
            assertEquals("ok", response.getBodyAsString().block());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void managedIdentityCredentialAcquiresTokenViaAzureNettyClient() throws Exception {
        long expiresOn = Instant.now().plusSeconds(3600).getEpochSecond();
        String tokenJson = "{\"access_token\":\"test-msi-token\",\"expires_on\":\"" + expiresOn
                + "\",\"resource\":\"https://database.windows.net/\",\"token_type\":\"Bearer\"}";

        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/metadata/identity/oauth2/token", exchange -> {
            byte[] body = tokenJson.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, body.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(body);
            }
        });
        server.start();
        try {
            String localEndpoint = "http://127.0.0.1:" + server.getAddress().getPort() + "/metadata/identity/oauth2/token";
            HttpClient nettyClient = HttpClient.createDefault();
            HttpClient redirectingClient = request -> {
                request.setUrl(localEndpoint);
                return nettyClient.send(request);
            };

            ManagedIdentityCredential credential = new ManagedIdentityCredentialBuilder()
                    .httpClient(redirectingClient)
                    .build();

            AccessToken token = credential.getTokenSync(
                    new TokenRequestContext().addScopes("https://database.windows.net//.default"));

            assertNotNull(token);
            assertEquals("test-msi-token", token.getToken());
        } finally {
            server.stop(0);
        }
    }
}
