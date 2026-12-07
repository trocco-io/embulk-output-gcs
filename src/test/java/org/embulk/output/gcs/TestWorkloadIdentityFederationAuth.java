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

import com.google.auth.oauth2.AwsSecurityCredentials;
import com.google.auth.oauth2.AwsSecurityCredentialsSupplier;
import com.google.auth.oauth2.ExternalAccountSupplierContext;
import org.embulk.config.ConfigException;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class TestWorkloadIdentityFederationAuth
{
    private static final String AUDIENCE =
            "//iam.googleapis.com/projects/123456789012/locations/global/workloadIdentityPools/my-pool/providers/my-provider";
    private static final String IMPERSONATION_URL =
            "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/my-sa@my-project.iam.gserviceaccount.com:generateAccessToken";
    private static final List<String> SCOPES = Collections.singletonList("https://www.googleapis.com/auth/devstorage.read_write");

    // Never asked for credentials: these tests stop before any request.
    private static final AwsSecurityCredentialsSupplier SUPPLIER = new AwsSecurityCredentialsSupplier()
    {
        @Override
        public AwsSecurityCredentials getCredentials(final ExternalAccountSupplierContext context)
        {
            throw new AssertionError("no credentials should be requested");
        }

        @Override
        public String getRegion(final ExternalAccountSupplierContext context)
        {
            throw new AssertionError("no region should be requested");
        }
    };

    @Test
    public void directAccessConfig()
    {
        final WorkloadIdentityFederationAuth auth = auth("{"
                + "\"type\": \"external_account\","
                + "\"audience\": \"" + AUDIENCE + "\","
                + "\"subject_token_type\": \"urn:ietf:params:aws:token-type:aws4_request\","
                + "\"token_url\": \"https://sts.googleapis.com/v1/token\""
                + "}");
        assertEquals(AUDIENCE, auth.getAudience());
        assertEquals("https://sts.googleapis.com/v1/token", auth.getTokenUrl());
        assertNull(auth.getServiceAccountEmail());
    }

    @Test
    public void impersonationConfig()
    {
        final WorkloadIdentityFederationAuth auth = auth("{"
                + "\"audience\": \"" + AUDIENCE + "\","
                + "\"service_account_impersonation_url\": \"" + IMPERSONATION_URL + "\""
                + "}");
        assertEquals("my-sa@my-project.iam.gserviceaccount.com", auth.getServiceAccountEmail());
        assertEquals(WorkloadIdentityFederationAuth.DEFAULT_TOKEN_URL, auth.getTokenUrl());
    }

    @Test
    public void credentialSourceIsIgnored()
    {
        final WorkloadIdentityFederationAuth auth = auth("{"
                + "\"audience\": \"" + AUDIENCE + "\","
                + "\"credential_source\": {"
                + "  \"environment_id\": \"aws1\","
                + "  \"region_url\": \"http://example.com/region\","
                + "  \"url\": \"http://example.com/credentials\","
                + "  \"regional_cred_verification_url\": \"https://example.com/verify\""
                + "}}");
        assertEquals(AUDIENCE, auth.getAudience());
    }

    @Test
    public void untrustedTokenUrls()
    {
        final String[] urls = {
            "https://example.com/v1/token",
            "https://sts.googleapis.com.example.com/v1/token",
            "https://sts.googleapis.com@example.com/v1/token",
            "https://example.com@sts.googleapis.com/v1/token",
            "https://sts.googleapis.com:8443/v1/token",
            "http://sts.googleapis.com/v1/token",
            "https://sts.googleapis.com/v1/token#fragment",
            "https://sts.googleapis.com/v1/token\nHost: example.com",
            "sts.googleapis.com/v1/token",
        };
        for (final String url : urls) {
            assertRejected("token_url", "{\"audience\": \"" + AUDIENCE + "\", \"token_url\": " + quote(url) + "}");
        }
    }

    @Test
    public void untrustedImpersonationUrls()
    {
        final String[] urls = {
            "https://example.com/v1/projects/-/serviceAccounts/my-sa@my-project.iam.gserviceaccount.com:generateAccessToken",
            "https://iamcredentials.googleapis.com.example.com/v1/projects/-/serviceAccounts/a@b.iam.gserviceaccount.com:generateAccessToken",
            "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/a@b.iam.gserviceaccount.com:signBlob",
            "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/:generateAccessToken",
            "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/a/b:generateAccessToken",
            // characters that would change the request URL built from the email
            "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/a@b.com%3Fx=1:generateAccessToken",
            "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/a@b.com%23x:generateAccessToken",
            "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/a@b.com%2F..%2Fx:generateAccessToken",
            "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/a@b.com:x:generateAccessToken",
            "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/a%20b@c.com:generateAccessToken",
            "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/no-at-sign:generateAccessToken",
        };
        for (final String url : urls) {
            assertRejected("service_account_impersonation_url",
                    "{\"audience\": \"" + AUDIENCE + "\", \"service_account_impersonation_url\": " + quote(url) + "}");
        }
    }

    @Test
    public void everyFormOfServiceAccountEmailIsAccepted()
    {
        final String[] emails = {
            "my-sa@my-project.iam.gserviceaccount.com",
            "my-project@appspot.gserviceaccount.com",
            "123456789012-compute@developer.gserviceaccount.com",
            "my-sa@my-project.example.com.iam.gserviceaccount.com",
        };
        for (final String email : emails) {
            final WorkloadIdentityFederationAuth auth = auth("{\"audience\": \"" + AUDIENCE + "\", \"service_account_impersonation_url\": "
                    + quote("https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/" + email + ":generateAccessToken") + "}");
            assertEquals(email, auth.getServiceAccountEmail());
        }
    }

    @Test
    public void otherCredentialTypes()
    {
        assertRejected("type", "{\"type\": \"service_account\", \"audience\": \"" + AUDIENCE + "\"}");
        assertRejected("AWS provider",
                "{\"audience\": \"" + AUDIENCE + "\", \"subject_token_type\": \"urn:ietf:params:oauth:token-type:jwt\"}");
    }

    @Test
    public void missingOrMalformedValues()
    {
        assertRejected("audience", "{}");
        assertRejected("audience", "{\"audience\": \"\"}");
        assertRejected("audience must be a string", "{\"audience\": 1}");
        assertRejected("not a JSON object", "[]");
        assertRejected("not a JSON object", "not json");
        assertRejected("audience is required", "null");
        assertRejected("not a JSON object", "");
    }

    private static WorkloadIdentityFederationAuth auth(final String json)
    {
        return WorkloadIdentityFederationAuth.fromConfigJson(json.getBytes(StandardCharsets.UTF_8), SUPPLIER, SCOPES);
    }

    private static void assertRejected(final String expectedInMessage, final String json)
    {
        try {
            auth(json);
        }
        catch (ConfigException e) {
            assertTrue(e.getMessage() + " should contain " + expectedInMessage, e.getMessage().contains(expectedInMessage));
            return;
        }
        fail("expected a ConfigException for " + json);
    }

    private static String quote(final String value)
    {
        return "\"" + value.replace("\\", "\\\\").replace("\n", "\\n").replace("\"", "\\\"") + "\"";
    }
}
