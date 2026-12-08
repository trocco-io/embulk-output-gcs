/*
 * Copyright 2026 The Embulk project
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.embulk.output.gcs;

import com.google.api.client.http.LowLevelHttpRequest;
import com.google.api.client.http.LowLevelHttpResponse;
import com.google.api.client.testing.http.MockHttpTransport;
import com.google.api.client.testing.http.MockLowLevelHttpRequest;
import com.google.api.client.testing.http.MockLowLevelHttpResponse;
import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.AwsSecurityCredentials;
import com.google.auth.oauth2.AwsSecurityCredentialsSupplier;
import com.google.auth.oauth2.ExternalAccountSupplierContext;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

import java.io.IOException;
import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.when;

/**
 * The requests made to fetch a token, and how the token is shared and renewed. Google's endpoints are replaced by
 * {@link FakeGoogle}; nothing here reaches the network.
 */
public class TestWorkloadIdentityFederationCredentials
{
    private static final String AUDIENCE =
            "//iam.googleapis.com/projects/123456789012/locations/global/workloadIdentityPools/my-pool/providers/my-provider";
    private static final String EMAIL = "my-sa@my-project.iam.gserviceaccount.com";
    private static final String TOKEN_URL = "https://sts.googleapis.com/v1/token";
    private static final String IMPERSONATION_URL =
            "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/" + EMAIL + ":generateAccessToken";
    private static final String STORAGE_SCOPE = "https://www.googleapis.com/auth/devstorage.read_write";
    private static final String CLOUD_PLATFORM_SCOPE = "https://www.googleapis.com/auth/cloud-platform";
    private static final List<String> SCOPES = Collections.singletonList(STORAGE_SCOPE);

    // A credential_source as found in a real file, pointing at hosts that must never be contacted.
    private static final String CREDENTIAL_SOURCE = "\"credential_source\": {"
            + "\"environment_id\": \"aws1\","
            + "\"region_url\": \"http://example.com/region\","
            + "\"url\": \"http://example.com/credentials\","
            + "\"regional_cred_verification_url\": \"https://example.com/verify\"}";
    private static final String DIRECT_CONFIG = "{\"audience\": \"" + AUDIENCE + "\", " + CREDENTIAL_SOURCE + "}";
    private static final String IMPERSONATION_CONFIG = "{\"audience\": \"" + AUDIENCE + "\", " + CREDENTIAL_SOURCE
            + ", \"service_account_impersonation_url\": \"" + IMPERSONATION_URL + "\"}";

    private static final AwsSecurityCredentialsSupplier SUPPLIER = new AwsSecurityCredentialsSupplier()
    {
        @Override
        public AwsSecurityCredentials getCredentials(final ExternalAccountSupplierContext context)
        {
            return new AwsSecurityCredentials("example-access-key-id", "example-secret-access-key", "example-session-token");
        }

        @Override
        public String getRegion(final ExternalAccountSupplierContext context)
        {
            return "ap-northeast-1";
        }
    };

    private final FakeGoogle google = new FakeGoogle();

    @Before
    public void clearCache()
    {
        WorkloadIdentityFederationCredentials.clearCache();
    }

    @Test
    public void directAccessAsksForTheRequestedScope() throws IOException
    {
        final AccessToken token = auth(DIRECT_CONFIG).fetchAccessToken();

        assertEquals("federated-1", token.getTokenValue());
        assertEquals(Collections.singletonList(TOKEN_URL), google.urls);
        assertEquals(STORAGE_SCOPE, formValue(google.bodies.get(0), "scope"));
    }

    @Test
    public void impersonationAsksForCloudPlatformThenTheRequestedScope() throws IOException
    {
        final AccessToken token = auth(IMPERSONATION_CONFIG).fetchAccessToken();

        assertEquals("impersonated-1", token.getTokenValue());
        assertEquals(2, google.urls.size());
        assertEquals(TOKEN_URL, google.urls.get(0));
        assertEquals(CLOUD_PLATFORM_SCOPE, formValue(google.bodies.get(0), "scope"));
        assertEquals(IMPERSONATION_URL, google.urls.get(1));
        assertTrue(google.bodies.get(1), google.bodies.get(1).contains("\"" + STORAGE_SCOPE + "\""));
        assertFalse(google.bodies.get(1), google.bodies.get(1).contains(CLOUD_PLATFORM_SCOPE));
    }

    @Test
    public void sameSettingsShareOneToken() throws IOException
    {
        final WorkloadIdentityFederationConfig config = config("example-session");

        final WorkloadIdentityFederationCredentials first =
                WorkloadIdentityFederationCredentials.getOrCreate(config, auth(DIRECT_CONFIG), SCOPES);
        final WorkloadIdentityFederationCredentials second =
                WorkloadIdentityFederationCredentials.getOrCreate(config, auth(DIRECT_CONFIG), SCOPES);

        assertSame(first, second);
        assertEquals(1, google.urls.size());
    }

    @Test
    public void differentSessionNamesDoNotShareAToken() throws IOException
    {
        final WorkloadIdentityFederationCredentials first =
                WorkloadIdentityFederationCredentials.getOrCreate(config("example-session-1"), auth(DIRECT_CONFIG), SCOPES);
        final WorkloadIdentityFederationCredentials second =
                WorkloadIdentityFederationCredentials.getOrCreate(config("example-session-2"), auth(DIRECT_CONFIG), SCOPES);

        assertNotSame(first, second);
        assertEquals(2, google.urls.size());
    }

    @Test
    public void failedFetchIsNotCached() throws IOException
    {
        final WorkloadIdentityFederationConfig config = config("example-session");
        google.failing = true;
        try {
            WorkloadIdentityFederationCredentials.getOrCreate(config, auth(DIRECT_CONFIG), SCOPES);
            fail("expected an IOException");
        }
        catch (IOException expected) {
            // the token exchange was refused
        }

        google.failing = false;
        final WorkloadIdentityFederationCredentials credentials =
                WorkloadIdentityFederationCredentials.getOrCreate(config, auth(DIRECT_CONFIG), SCOPES);

        assertEquals("federated-2", credentials.getAccessToken().getTokenValue());
    }

    @Test
    public void expiredTokenIsFetchedAgain() throws IOException
    {
        // Shorter than the margin within which the library treats a token as expired.
        google.expiresInSeconds = 60;
        final WorkloadIdentityFederationCredentials credentials =
                WorkloadIdentityFederationCredentials.getOrCreate(config("example-session"), auth(DIRECT_CONFIG), SCOPES);
        assertEquals(1, google.urls.size());

        google.expiresInSeconds = 3600;
        final URI storage = URI.create("https://storage.googleapis.com/");
        final Map<String, List<String>> headers = credentials.getRequestMetadata(storage);

        assertEquals(Collections.singletonList("Bearer federated-2"), headers.get("Authorization"));
        assertEquals(2, google.urls.size());

        credentials.getRequestMetadata(storage);
        assertEquals(2, google.urls.size());
    }

    private WorkloadIdentityFederationAuth auth(final String configJson)
    {
        return WorkloadIdentityFederationAuth.fromConfigJson(
                configJson.getBytes(StandardCharsets.UTF_8), SUPPLIER, SCOPES, () -> google);
    }

    private static WorkloadIdentityFederationConfig config(final String sessionName)
    {
        final WorkloadIdentityFederationConfig config = Mockito.mock(WorkloadIdentityFederationConfig.class);
        when(config.getAwsRoleArn()).thenReturn("arn:aws:iam::123456789012:role/example-role");
        when(config.getAwsRoleSessionName()).thenReturn(sessionName);
        when(config.getAwsRegion()).thenReturn("ap-northeast-1");
        return config;
    }

    private static String formValue(final String body, final String name) throws IOException
    {
        for (final String pair : body.split("&")) {
            final int separator = pair.indexOf('=');
            if (separator > 0 && URLDecoder.decode(pair.substring(0, separator), "UTF-8").equals(name)) {
                return URLDecoder.decode(pair.substring(separator + 1), "UTF-8");
            }
        }
        return null;
    }

    /**
     * Answers the token exchange and generateAccessToken, records every request, and fails any request to
     * another URL.
     */
    private static class FakeGoogle
            extends MockHttpTransport
    {
        final List<String> urls = new ArrayList<>();
        final List<String> bodies = new ArrayList<>();
        boolean failing;
        int expiresInSeconds = 3600;

        @Override
        public LowLevelHttpRequest buildRequest(final String method, final String url)
        {
            return new MockLowLevelHttpRequest(url)
            {
                @Override
                public LowLevelHttpResponse execute() throws IOException
                {
                    urls.add(url);
                    bodies.add(getContentAsString());
                    return respond(url, urls.size());
                }
            };
        }

        private LowLevelHttpResponse respond(final String url, final int number) throws IOException
        {
            final MockLowLevelHttpResponse response = new MockLowLevelHttpResponse().setContentType("application/json");
            if (TOKEN_URL.equals(url) && failing) {
                return response.setStatusCode(400)
                        .setContent("{\"error\": \"invalid_grant\", \"error_description\": \"refused\"}");
            }
            if (TOKEN_URL.equals(url)) {
                return response.setContent("{\"access_token\": \"federated-" + number + "\","
                        + "\"issued_token_type\": \"urn:ietf:params:oauth:token-type:access_token\","
                        + "\"token_type\": \"Bearer\","
                        + "\"expires_in\": " + expiresInSeconds + "}");
            }
            if (IMPERSONATION_URL.equals(url)) {
                final Instant expireTime = Instant.now().plusSeconds(expiresInSeconds).truncatedTo(ChronoUnit.SECONDS);
                return response.setContent("{\"accessToken\": \"impersonated-1\", \"expireTime\": \"" + expireTime + "\"}");
            }
            throw new IOException("unexpected request to " + url);
        }
    }
}
