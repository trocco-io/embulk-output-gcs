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
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.model.AssumeRoleRequest;
import software.amazon.awssdk.services.sts.model.AssumeRoleResponse;
import software.amazon.awssdk.services.sts.model.Credentials;
import software.amazon.awssdk.services.sts.model.StsException;

import java.io.IOException;
import java.time.Instant;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class TestAwsRoleCredentialsSupplier
{
    private static final String ROLE_ARN = "arn:aws:iam::123456789012:role/example-role";
    private static final String SESSION_NAME = "trc-example-external-id";

    @Test
    public void assumesTheRoleWithTheSessionName() throws IOException
    {
        final StsClient sts = Mockito.mock(StsClient.class);
        when(sts.assumeRole(any(AssumeRoleRequest.class))).thenReturn(response("key-1", Instant.now().plusSeconds(3600)));
        final AwsRoleCredentialsSupplier supplier = new AwsRoleCredentialsSupplier(ROLE_ARN, SESSION_NAME, "ap-northeast-1", sts);

        final AwsSecurityCredentials credentials = supplier.getCredentials(null);

        assertEquals("key-1", credentials.getAccessKeyId());
        assertEquals("ap-northeast-1", supplier.getRegion(null));
        final ArgumentCaptor<AssumeRoleRequest> request = ArgumentCaptor.forClass(AssumeRoleRequest.class);
        verify(sts).assumeRole(request.capture());
        assertEquals(ROLE_ARN, request.getValue().roleArn());
        assertEquals(SESSION_NAME, request.getValue().roleSessionName());
    }

    @Test
    public void reusesCredentialsUntilTheyAreAboutToExpire() throws IOException
    {
        final StsClient sts = Mockito.mock(StsClient.class);
        when(sts.assumeRole(any(AssumeRoleRequest.class))).thenReturn(response("key-1", Instant.now().plusSeconds(3600)));
        final AwsRoleCredentialsSupplier supplier = new AwsRoleCredentialsSupplier(ROLE_ARN, SESSION_NAME, "ap-northeast-1", sts);

        supplier.getCredentials(null);
        supplier.getCredentials(null);

        verify(sts, times(1)).assumeRole(any(AssumeRoleRequest.class));
    }

    @Test
    public void assumesTheRoleAgainWhenCredentialsAreAboutToExpire() throws IOException
    {
        final StsClient sts = Mockito.mock(StsClient.class);
        when(sts.assumeRole(any(AssumeRoleRequest.class)))
                .thenReturn(response("key-1", Instant.now().plusSeconds(60)))
                .thenReturn(response("key-2", Instant.now().plusSeconds(3600)));
        final AwsRoleCredentialsSupplier supplier = new AwsRoleCredentialsSupplier(ROLE_ARN, SESSION_NAME, "ap-northeast-1", sts);

        assertEquals("key-1", supplier.getCredentials(null).getAccessKeyId());
        assertEquals("key-2", supplier.getCredentials(null).getAccessKeyId());
    }

    @Test
    public void reportsAFailureAsIOException()
    {
        final StsClient sts = Mockito.mock(StsClient.class);
        when(sts.assumeRole(any(AssumeRoleRequest.class))).thenThrow(StsException.builder().message("access denied").build());
        final AwsRoleCredentialsSupplier supplier = new AwsRoleCredentialsSupplier(ROLE_ARN, SESSION_NAME, "ap-northeast-1", sts);

        try {
            supplier.getCredentials(null);
            fail("expected an IOException");
        }
        catch (IOException e) {
            assertEquals(StsException.class, e.getCause().getClass());
        }
    }

    private static AssumeRoleResponse response(final String accessKeyId, final Instant expiration)
    {
        return AssumeRoleResponse.builder()
                .credentials(Credentials.builder()
                        .accessKeyId(accessKeyId)
                        .secretAccessKey("secret")
                        .sessionToken("token")
                        .expiration(expiration)
                        .build())
                .build();
    }
}
