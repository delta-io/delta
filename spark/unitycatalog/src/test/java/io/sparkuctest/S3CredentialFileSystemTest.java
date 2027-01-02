/*
 * Copyright (2026) The Delta Lake Project Authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.sparkuctest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Files;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;

public class S3CredentialFileSystemTest {

  public static final class StaticSessionCredentialsProvider implements AwsCredentialsProvider {
    private final AwsSessionCredentials credentials;

    public StaticSessionCredentialsProvider(Configuration conf) {
      this.credentials =
          AwsSessionCredentials.create(
              conf.get("test.provider.access.key"),
              conf.get("test.provider.secret.key"),
              conf.get("test.provider.session.token"));
    }

    @Override
    public AwsCredentials resolveCredentials() {
      return credentials;
    }
  }

  @Test
  public void defaultModeAcceptsPerBucketKeysAndRejectsStsKeys(@TempDir java.nio.file.Path tempDir)
      throws Exception {
    Path s3Path = new Path("s3://" + UnityCatalogSupport.FAKE_S3_BUCKET + tempDir.toAbsolutePath());

    S3CredentialFileSystem matchingFs =
        newFileSystem(
            staticPropsConf(
                UnityCatalogSupport.FAKE_S3_ACCESS_KEY,
                UnityCatalogSupport.FAKE_S3_SECRET_KEY,
                UnityCatalogSupport.FAKE_S3_SESSION_TOKEN));
    assertThat(matchingFs.listStatus(s3Path)).isEmpty();

    S3CredentialFileSystem stsFs =
        newFileSystem(
            staticPropsConf(
                UnityCatalogSupport.FAKE_STS_ACCESS_KEY,
                UnityCatalogSupport.FAKE_STS_SECRET_KEY,
                UnityCatalogSupport.FAKE_STS_SESSION_TOKEN));
    assertThatThrownBy(() -> stsFs.listStatus(s3Path)).isInstanceOf(AssertionError.class);
  }

  @Test
  public void stsExpectedModeAcceptsStsKeysAndRejectsPerBucketFallback(
      @TempDir java.nio.file.Path tempDir) throws Exception {
    java.nio.file.Path marker = tempDir.resolve("marker");
    Files.createFile(marker);
    Path s3Path = new Path("s3://" + UnityCatalogSupport.FAKE_S3_BUCKET + tempDir.toAbsolutePath());

    Configuration matchingStatic =
        withExpectedSts(
            staticPropsConf(
                UnityCatalogSupport.FAKE_STS_ACCESS_KEY,
                UnityCatalogSupport.FAKE_STS_SECRET_KEY,
                UnityCatalogSupport.FAKE_STS_SESSION_TOKEN));
    assertThat(newFileSystem(matchingStatic).listStatus(s3Path)).hasSize(1);

    Configuration fallbackStatic =
        withExpectedSts(
            staticPropsConf(
                UnityCatalogSupport.FAKE_S3_ACCESS_KEY,
                UnityCatalogSupport.FAKE_S3_SECRET_KEY,
                UnityCatalogSupport.FAKE_S3_SESSION_TOKEN));
    assertThatThrownBy(() -> newFileSystem(fallbackStatic).listStatus(s3Path))
        .isInstanceOf(AssertionError.class);

    Configuration matchingProvider =
        withExpectedSts(
            providerConf(
                UnityCatalogSupport.FAKE_STS_ACCESS_KEY,
                UnityCatalogSupport.FAKE_STS_SECRET_KEY,
                UnityCatalogSupport.FAKE_STS_SESSION_TOKEN));
    assertThat(newFileSystem(matchingProvider).listStatus(s3Path)).hasSize(1);

    Configuration fallbackProvider =
        withExpectedSts(
            providerConf(
                UnityCatalogSupport.FAKE_S3_ACCESS_KEY,
                UnityCatalogSupport.FAKE_S3_SECRET_KEY,
                UnityCatalogSupport.FAKE_S3_SESSION_TOKEN));
    assertThatThrownBy(() -> newFileSystem(fallbackProvider).listStatus(s3Path))
        .isInstanceOf(AssertionError.class);
  }

  private static S3CredentialFileSystem newFileSystem(Configuration conf) {
    S3CredentialFileSystem fs = new S3CredentialFileSystem();
    fs.setConf(conf);
    return fs;
  }

  private static Configuration staticPropsConf(
      String accessKey, String secretKey, String sessionToken) {
    Configuration conf = new Configuration(false);
    conf.set("fs.s3a.access.key", accessKey);
    conf.set("fs.s3a.secret.key", secretKey);
    conf.set("fs.s3a.session.token", sessionToken);
    return conf;
  }

  private static Configuration providerConf(
      String accessKey, String secretKey, String sessionToken) {
    Configuration conf = new Configuration(false);
    conf.set("fs.s3a.aws.credentials.provider", StaticSessionCredentialsProvider.class.getName());
    conf.set("test.provider.access.key", accessKey);
    conf.set("test.provider.secret.key", secretKey);
    conf.set("test.provider.session.token", sessionToken);
    return conf;
  }

  private static Configuration withExpectedSts(Configuration conf) {
    conf.set(S3CredentialFileSystem.EXPECTED_ACCESS_KEY, UnityCatalogSupport.FAKE_STS_ACCESS_KEY);
    conf.set(S3CredentialFileSystem.EXPECTED_SECRET_KEY, UnityCatalogSupport.FAKE_STS_SECRET_KEY);
    conf.set(
        S3CredentialFileSystem.EXPECTED_SESSION_TOKEN, UnityCatalogSupport.FAKE_STS_SESSION_TOKEN);
    return conf;
  }
}
