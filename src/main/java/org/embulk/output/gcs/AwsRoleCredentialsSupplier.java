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
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.model.AssumeRoleRequest;
import software.amazon.awssdk.services.sts.model.Credentials;

import java.io.IOException;
import java.time.Instant;

/**
 * Supplies AWS security credentials by assuming an IAM role, and assumes the role again shortly before the
 * credentials expire. The base credentials come from the environment the plugin runs in (the default AWS
 * credentials chain).
 */
class AwsRoleCredentialsSupplier
        implements AwsSecurityCredentialsSupplier
{
    private static final Logger logger = LoggerFactory.getLogger(AwsRoleCredentialsSupplier.class);

    // One hour is the maximum when the base credentials are themselves role credentials (role chaining).
    private static final int SESSION_DURATION_SECONDS = 3600;
    private static final int REFRESH_THRESHOLD_SECONDS = 300;

    private final String roleArn;
    private final String sessionName;
    private final String region;
    // Created on first use, so that building the supplier does not open a client that is never needed.
    private StsClient stsClient;

    private Credentials currentCredentials;

    AwsRoleCredentialsSupplier(final String roleArn, final String sessionName, final String region)
    {
        this(roleArn, sessionName, region, null);
    }

    AwsRoleCredentialsSupplier(final String roleArn, final String sessionName, final String region, final StsClient stsClient)
    {
        this.roleArn = roleArn;
        this.sessionName = sessionName;
        this.region = region;
        this.stsClient = stsClient;
    }

    @Override
    public synchronized AwsSecurityCredentials getCredentials(final ExternalAccountSupplierContext context) throws IOException
    {
        if (shouldRefresh()) {
            assumeRole();
        }
        return new AwsSecurityCredentials(
                currentCredentials.accessKeyId(),
                currentCredentials.secretAccessKey(),
                currentCredentials.sessionToken());
    }

    @Override
    public String getRegion(final ExternalAccountSupplierContext context)
    {
        return region;
    }

    private boolean shouldRefresh()
    {
        if (currentCredentials == null || currentCredentials.expiration() == null) {
            return true;
        }
        return Instant.now().plusSeconds(REFRESH_THRESHOLD_SECONDS).isAfter(currentCredentials.expiration());
    }

    private void assumeRole() throws IOException
    {
        logger.info("Assuming the AWS role for Workload Identity Federation");
        try {
            if (stsClient == null) {
                stsClient = StsClient.builder()
                        .region(Region.of(region))
                        .credentialsProvider(DefaultCredentialsProvider.create())
                        // The only HTTP client in the bundle. Naming it avoids depending on service discovery.
                        .httpClientBuilder(UrlConnectionHttpClient.builder())
                        .build();
            }
            currentCredentials = stsClient.assumeRole(AssumeRoleRequest.builder()
                    .roleArn(roleArn)
                    .roleSessionName(sessionName)
                    .durationSeconds(SESSION_DURATION_SECONDS)
                    .build()).credentials();
        }
        catch (RuntimeException e) {
            throw new IOException("Failed to assume the AWS role for Workload Identity Federation: " + e.getMessage(), e);
        }
    }
}
