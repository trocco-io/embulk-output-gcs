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

import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.GoogleCredentials;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Google credentials backed by Workload Identity Federation. The access token is fetched again through the
 * whole chain (AWS role, Google token exchange, optional service account impersonation) when it expires.
 */
class WorkloadIdentityFederationCredentials
        extends GoogleCredentials
{
    // Embulk creates a client for the transaction and for every task. They share one set of credentials.
    private static final Map<List<Object>, WorkloadIdentityFederationCredentials> CACHE = new ConcurrentHashMap<>();

    private final WorkloadIdentityFederationAuth auth;

    private WorkloadIdentityFederationCredentials(final WorkloadIdentityFederationAuth auth, final AccessToken accessToken)
    {
        super(GoogleCredentials.newBuilder().setAccessToken(accessToken));
        this.auth = auth;
    }

    static WorkloadIdentityFederationCredentials getOrCreate(final WorkloadIdentityFederationConfig config, final List<String> scopes)
            throws IOException
    {
        final AwsRoleCredentialsSupplier supplier = new AwsRoleCredentialsSupplier(
                config.getAwsRoleArn(), config.getAwsRoleSessionName(), config.getAwsRegion());
        return getOrCreate(config, WorkloadIdentityFederationAuth.fromConfigJson(config.getConfig().getContent(), supplier, scopes), scopes);
    }

    // Synchronized so that tasks starting at the same time wait for one token instead of each fetching their own.
    static synchronized WorkloadIdentityFederationCredentials getOrCreate(
            final WorkloadIdentityFederationConfig config, final WorkloadIdentityFederationAuth auth, final List<String> scopes)
            throws IOException
    {
        // Everything that decides whose token this is. The session name is part of it: it identifies the connection.
        final List<Object> key = Arrays.<Object>asList(
                config.getAwsRoleArn(),
                config.getAwsRoleSessionName(),
                config.getAwsRegion(),
                auth.getAudience(),
                auth.getTokenUrl(),
                auth.getServiceAccountEmail(),
                scopes);
        final WorkloadIdentityFederationCredentials cached = CACHE.get(key);
        if (cached != null) {
            return cached;
        }
        final WorkloadIdentityFederationCredentials created = new WorkloadIdentityFederationCredentials(auth, auth.fetchAccessToken());
        CACHE.put(key, created);
        return created;
    }

    @Override
    public AccessToken refreshAccessToken() throws IOException
    {
        return auth.fetchAccessToken();
    }

    static void clearCache()
    {
        CACHE.clear();
    }
}
