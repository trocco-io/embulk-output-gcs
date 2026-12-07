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

import org.embulk.util.config.Config;
import org.embulk.util.config.ConfigDefault;
import org.embulk.util.config.Task;
import org.embulk.util.config.units.LocalFile;

/**
 * Settings for auth_method: workload_identity_federation.
 * The keys are the same as in the BigQuery plugins.
 */
public interface WorkloadIdentityFederationConfig
        extends Task
{
    // The credential configuration file downloaded from Google Cloud (type: external_account).
    @Config("config")
    LocalFile getConfig();

    @Config("aws_role_arn")
    String getAwsRoleArn();

    @Config("aws_role_session_name")
    @ConfigDefault("\"embulk-output-gcs\"")
    String getAwsRoleSessionName();

    @Config("aws_region")
    @ConfigDefault("\"ap-northeast-1\"")
    String getAwsRegion();
}
