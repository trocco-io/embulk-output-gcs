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

import com.google.api.client.json.GenericJson;
import com.google.api.client.json.gson.GsonFactory;
import com.google.auth.http.HttpTransportFactory;
import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.AwsCredentials;
import com.google.auth.oauth2.AwsSecurityCredentialsSupplier;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.auth.oauth2.ImpersonatedCredentials;
import org.embulk.config.ConfigException;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.regex.Pattern;

/**
 * Exchanges AWS role credentials for a Google access token, as described by a Workload Identity Federation
 * credential configuration file.
 *
 * Only audience, token_url and service_account_impersonation_url are read from the file. credential_source is
 * never read: the AWS credentials and region come from the plugin settings, so no request goes to a URL
 * written in the file other than the token endpoint checked below.
 */
class WorkloadIdentityFederationAuth
{
    static final String AWS_SUBJECT_TOKEN_TYPE = "urn:ietf:params:aws:token-type:aws4_request";
    static final String DEFAULT_TOKEN_URL = "https://sts.googleapis.com/v1/token";

    private static final String EXTERNAL_ACCOUNT_TYPE = "external_account";
    private static final String TOKEN_URL_HOST = "sts.googleapis.com";
    private static final String IMPERSONATION_URL_HOST = "iamcredentials.googleapis.com";
    private static final String IMPERSONATION_URL_PATH_PREFIX = "/v1/projects/-/serviceAccounts/";
    private static final String IMPERSONATION_URL_PATH_SUFFIX = ":generateAccessToken";
    private static final Pattern SERVICE_ACCOUNT_EMAIL = Pattern.compile("[A-Za-z0-9._-]+@[A-Za-z0-9.-]+");
    private static final int TOKEN_LIFETIME_SECONDS = 3600;
    private static final List<String> CLOUD_PLATFORM_SCOPE =
            Collections.singletonList("https://www.googleapis.com/auth/cloud-platform");

    private final AwsSecurityCredentialsSupplier awsCredentialsSupplier;
    private final String audience;
    private final String tokenUrl;
    private final String serviceAccountEmail;
    private final List<String> scopes;
    // null except in tests: the library's default transport is used.
    private final HttpTransportFactory transportFactory;

    private WorkloadIdentityFederationAuth(
            final AwsSecurityCredentialsSupplier awsCredentialsSupplier,
            final String audience,
            final String tokenUrl,
            final String serviceAccountEmail,
            final List<String> scopes,
            final HttpTransportFactory transportFactory)
    {
        this.awsCredentialsSupplier = awsCredentialsSupplier;
        this.audience = audience;
        this.tokenUrl = tokenUrl;
        this.serviceAccountEmail = serviceAccountEmail;
        this.scopes = scopes;
        this.transportFactory = transportFactory;
    }

    /**
     * @param configJson content of the credential configuration file
     * @throws ConfigException when the file is not a configuration this plugin can use safely
     */
    static WorkloadIdentityFederationAuth fromConfigJson(
            final byte[] configJson,
            final AwsSecurityCredentialsSupplier awsCredentialsSupplier,
            final List<String> scopes)
    {
        return fromConfigJson(configJson, awsCredentialsSupplier, scopes, null);
    }

    static WorkloadIdentityFederationAuth fromConfigJson(
            final byte[] configJson,
            final AwsSecurityCredentialsSupplier awsCredentialsSupplier,
            final List<String> scopes,
            final HttpTransportFactory transportFactory)
    {
        final GenericJson json = parse(configJson);

        final String type = stringValue(json, "type");
        if (type != null && !EXTERNAL_ACCOUNT_TYPE.equals(type)) {
            throw new ConfigException("workload_identity_federation.config: type must be " + EXTERNAL_ACCOUNT_TYPE);
        }
        final String subjectTokenType = stringValue(json, "subject_token_type");
        if (subjectTokenType != null && !AWS_SUBJECT_TOKEN_TYPE.equals(subjectTokenType)) {
            throw new ConfigException("workload_identity_federation.config: only a configuration for an AWS provider is supported");
        }
        final String audience = stringValue(json, "audience");
        if (audience == null || audience.isEmpty()) {
            throw new ConfigException("workload_identity_federation.config: audience is required");
        }

        final String tokenUrl = stringValue(json, "token_url");
        if (tokenUrl != null) {
            requireHost("token_url", tokenUrl, TOKEN_URL_HOST);
        }
        final String impersonationUrl = stringValue(json, "service_account_impersonation_url");

        return new WorkloadIdentityFederationAuth(
                awsCredentialsSupplier,
                audience,
                tokenUrl != null ? tokenUrl : DEFAULT_TOKEN_URL,
                impersonationUrl != null ? serviceAccountEmail(impersonationUrl) : null,
                new ArrayList<>(scopes),
                transportFactory);
    }

    /**
     * Runs the checks of {@link #fromConfigJson} without anything that can fetch a token.
     *
     * @throws ConfigException when the file is not a configuration this plugin can use safely
     */
    static void validateConfigJson(final byte[] configJson)
    {
        fromConfigJson(configJson, null, Collections.<String>emptyList());
    }

    String getAudience()
    {
        return audience;
    }

    String getTokenUrl()
    {
        return tokenUrl;
    }

    // null when the configuration grants access to the federated identity directly
    String getServiceAccountEmail()
    {
        return serviceAccountEmail;
    }

    AccessToken fetchAccessToken() throws IOException
    {
        final AwsCredentials.Builder federated = AwsCredentials.newBuilder()
                .setAwsSecurityCredentialsSupplier(awsCredentialsSupplier)
                .setAudience(audience)
                .setTokenUrl(tokenUrl)
                .setSubjectTokenType(AWS_SUBJECT_TOKEN_TYPE);
        if (transportFactory != null) {
            federated.setHttpTransportFactory(transportFactory);
        }
        if (serviceAccountEmail == null) {
            final GoogleCredentials credentials = federated.setScopes(scopes).build();
            credentials.refresh();
            return credentials.getAccessToken();
        }

        // generateAccessToken only accepts a token with the cloud-platform scope. The requested scopes limit
        // the service account's token instead.
        final ImpersonatedCredentials.Builder impersonated = ImpersonatedCredentials.newBuilder()
                .setSourceCredentials(federated.setScopes(CLOUD_PLATFORM_SCOPE).build())
                // Always Google's own endpoint. The URL in the file is only used to read the email address.
                .setTargetPrincipal(serviceAccountEmail)
                .setScopes(scopes)
                .setLifetime(TOKEN_LIFETIME_SECONDS);
        if (transportFactory != null) {
            impersonated.setHttpTransportFactory(transportFactory);
        }
        final ImpersonatedCredentials credentials = impersonated.build();
        credentials.refresh();
        return credentials.getAccessToken();
    }

    private static GenericJson parse(final byte[] configJson)
    {
        try {
            return GsonFactory.getDefaultInstance().fromInputStream(
                    new ByteArrayInputStream(configJson), StandardCharsets.UTF_8, GenericJson.class);
        }
        catch (IOException | RuntimeException e) {
            throw new ConfigException("workload_identity_federation.config is not a JSON object");
        }
    }

    private static String stringValue(final GenericJson json, final String key)
    {
        final Object value = json.get(key);
        if (value == null) {
            return null;
        }
        if (!(value instanceof String)) {
            throw new ConfigException("workload_identity_federation.config: " + key + " must be a string");
        }
        return (String) value;
    }

    // The host must match exactly. A suffix or substring match would accept sts.googleapis.com.example.com.
    private static URI requireHost(final String key, final String url, final String host)
    {
        final URI uri;
        try {
            uri = new URI(url);
        }
        catch (URISyntaxException e) {
            throw untrusted(key, host);
        }
        if (!"https".equals(uri.getScheme())
                || !host.equals(uri.getHost())
                || uri.getRawUserInfo() != null
                || uri.getPort() != -1
                || uri.getRawFragment() != null) {
            throw untrusted(key, host);
        }
        return uri;
    }

    private static String serviceAccountEmail(final String impersonationUrl)
    {
        final String key = "service_account_impersonation_url";
        final String path = requireHost(key, impersonationUrl, IMPERSONATION_URL_HOST).getPath();
        if (path == null || !path.startsWith(IMPERSONATION_URL_PATH_PREFIX) || !path.endsWith(IMPERSONATION_URL_PATH_SUFFIX)) {
            throw new ConfigException("workload_identity_federation.config: " + key + " is not a generateAccessToken URL of a service account");
        }
        final String email = path.substring(
                IMPERSONATION_URL_PATH_PREFIX.length(), path.length() - IMPERSONATION_URL_PATH_SUFFIX.length());
        // The email goes into a request URL, so only the characters of a service account email are accepted.
        if (!SERVICE_ACCOUNT_EMAIL.matcher(email).matches()) {
            throw new ConfigException("workload_identity_federation.config: " + key + " is not a generateAccessToken URL of a service account");
        }
        return email;
    }

    private static ConfigException untrusted(final String key, final String host)
    {
        return new ConfigException("workload_identity_federation.config: " + key + " must be a URL of https://" + host + "/");
    }
}
