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

import org.embulk.EmbulkTestRuntime;
import org.embulk.config.ConfigException;
import org.embulk.config.ConfigSource;
import org.junit.Rule;
import org.junit.Test;

import java.util.Collections;

import static org.embulk.output.gcs.GcsOutputPlugin.CONFIG_MAPPER;
import static org.embulk.output.gcs.GcsOutputPlugin.CONFIG_MAPPER_FACTORY;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * auth_method: workload_identity_federation in the plugin configuration. Nothing here reaches the network.
 */
public class TestGcsAuthenticationWorkloadIdentityFederation
{
    private static final String AUDIENCE =
            "//iam.googleapis.com/projects/123456789012/locations/global/workloadIdentityPools/my-pool/providers/my-provider";

    @Rule
    public EmbulkTestRuntime runtime = new EmbulkTestRuntime();

    @Test
    public void settingsAreReadWithDefaults()
    {
        final WorkloadIdentityFederationConfig config = task("{\"audience\": \"" + AUDIENCE + "\"}")
                .getWorkloadIdentityFederation().get();

        assertEquals("arn:aws:iam::123456789012:role/my-role", config.getAwsRoleArn());
        assertEquals("embulk-output-gcs", config.getAwsRoleSessionName());
        assertEquals("ap-northeast-1", config.getAwsRegion());
        assertTrue(new String(config.getConfig().getContent()).contains(AUDIENCE));
    }

    @Test
    public void untrustedTokenUrlIsRejectedBeforeAnyRequest() throws Exception
    {
        final PluginTask task = task("{\"audience\": \"" + AUDIENCE + "\", \"token_url\": \"https://sts.googleapis.com.example.com/v1/token\"}");
        try {
            new GcsAuthentication(task);
            fail("expected ConfigException");
        }
        catch (ConfigException e) {
            assertTrue(e.getMessage(), e.getMessage().contains("token_url"));
        }
    }

    @Test
    public void missingBlockIsRejected()
    {
        try {
            new GcsOutputPlugin().transaction(config(), 1, taskSource -> Collections.emptyList());
            fail("expected ConfigException");
        }
        catch (ConfigException e) {
            assertEquals("If auth_method is workload_identity_federation, you have to set workload_identity_federation", e.getMessage());
        }
    }

    @Test
    public void unusableConfigIsRejectedInTransaction()
    {
        final ConfigSource config = config().set("workload_identity_federation",
                wif("{\"audience\": \"" + AUDIENCE + "\", \"token_url\": \"https://sts.googleapis.com.example.com/v1/token\"}"));
        try {
            new GcsOutputPlugin().transaction(config, 1, taskSource -> Collections.emptyList());
            fail("expected ConfigException");
        }
        catch (ConfigException e) {
            assertTrue(e.getMessage(), e.getMessage().contains("token_url"));
        }
    }

    private static PluginTask task(final String wifConfigJson)
    {
        return CONFIG_MAPPER.map(config().set("workload_identity_federation", wif(wifConfigJson)), PluginTask.class);
    }

    private static ConfigSource wif(final String wifConfigJson)
    {
        return CONFIG_MAPPER_FACTORY.newConfigSource()
                .set("config", CONFIG_MAPPER_FACTORY.newConfigSource().set("content", wifConfigJson))
                .set("aws_role_arn", "arn:aws:iam::123456789012:role/my-role");
    }

    private static ConfigSource config()
    {
        return CONFIG_MAPPER_FACTORY.newConfigSource()
                .set("type", "gcs")
                .set("bucket", "my-bucket")
                .set("path_prefix", "my-prefix")
                .set("file_ext", ".csv")
                .set("auth_method", "workload_identity_federation");
    }
}
