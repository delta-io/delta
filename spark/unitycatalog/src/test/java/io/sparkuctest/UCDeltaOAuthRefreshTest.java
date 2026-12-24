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

import com.auth0.jwt.JWT;
import io.sparkuctest.mock.MockOAuthBroker;
import io.unitycatalog.client.ApiClient;
import io.unitycatalog.client.ApiClientBuilder;
import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.api.CatalogsApi;
import io.unitycatalog.client.api.GrantsApi;
import io.unitycatalog.client.auth.TokenProvider;
import io.unitycatalog.client.model.PermissionsChange;
import io.unitycatalog.client.model.Privilege;
import io.unitycatalog.client.model.SecurableType;
import io.unitycatalog.client.model.UpdatePermissions;
import java.time.Duration;
import java.time.Instant;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIf;

/** Verifies that the connector renews OAuth access tokens and UC rejects expired tokens. */
@DisabledIf(
    value = "isUCRemoteConfigured",
    disabledReason =
        "Requires the local mock OAuth broker; a remote UC server has no broker to count issuance.")
public class UCDeltaOAuthRefreshTest extends UCDeltaTableIntegrationBaseTest {

  private static final Duration ACCESS_TOKEN_LIFETIME = Duration.ofSeconds(10);

  /** Slack past exp for UC to start rejecting the token (JWT exp has one-second granularity). */
  private static final Duration EXPIRY_REJECTION_GRACE = Duration.ofSeconds(5);

  /** Shorten UC's token lifetime from its 24h default so expiry is observable in a test. */
  @Override
  protected Properties serverProperties() {
    Properties props = super.serverProperties();
    props.setProperty("server.access-token-timeout", ACCESS_TOKEN_LIFETIME.toString());
    return props;
  }

  /** Cap the advertised lifetime at 1s so the token is always due for renewal. */
  @Override
  protected long oauthTokenMaxLifetimeSeconds() {
    return 1;
  }

  @Test
  public void renewsTokenAcrossOperations() throws Exception {
    UnityCatalogInfo uc = unityCatalogInfo();
    // Fetch the frozen token before counting renewals from the Spark operations.
    String frozenToken =
        TokenProvider.create(
                Map.of(
                    "type", "oauth",
                    "oauth.uri", uc.oauthTokenUri(),
                    "oauth.clientId", uc.oauthClientId(),
                    "oauth.clientSecret", uc.oauthClientSecret()))
            .accessToken();
    Date exp = JWT.decode(frozenToken).getExpiresAt();
    assertThat(exp).as("UC-internal access token carries an exp claim").isNotNull();
    Instant expiresAt = exp.toInstant();
    assertThat(Duration.between(Instant.now(), expiresAt))
        .as("remaining lifetime of the UC-internal access token")
        .isPositive()
        .isLessThanOrEqualTo(ACCESS_TOKEN_LIFETIME.plusSeconds(2));
    CatalogsApi frozenCatalogs =
        new CatalogsApi(
            ApiClientBuilder.create()
                .uri(uc.serverUri())
                .tokenProvider(TokenProvider.create(Map.of("type", "static", "token", frozenToken)))
                .build());
    assertThat(frozenCatalogs.getCatalogWithHttpInfo(uc.catalogName(), false).getStatusCode())
        .as("UC accepts the frozen token before it expires")
        .isEqualTo(200);

    int before = oauthIssuedTokenCount();
    // Captured mid-run (inside the lambda) to show the count keeps growing across operations.
    int[] afterFirstOp = {0};

    withNewTable(
        "oauth_refresh_tbl",
        "a INT, id BIGINT",
        TableType.MANAGED,
        fullName -> {
          sql("INSERT INTO %s VALUES (1, 10)", fullName);
          afterFirstOp[0] = oauthIssuedTokenCount();
          sql("SELECT * FROM %s", fullName);
          sql("INSERT INTO %s VALUES (2, 20)", fullName);
          check(fullName, List.of(row("1", "10"), row("2", "20")));
        });

    int after = oauthIssuedTokenCount();
    // With a 1s lifetime cap the connector is always past its ~30s renewal lead, so it re-runs the
    // client-credentials grant on each authenticated call. Proving *renewal* (not a one-time issue)
    // requires the count to grow as the connector first authenticates AND to keep growing across
    // later operations -- i.e. the token is genuinely re-acquired, not fetched once and cached.
    assertThat(afterFirstOp[0])
        .as("token issued once the connector authenticates")
        .isGreaterThan(before);
    assertThat(after)
        .as("token re-issued across later operations (renewal exercised)")
        .isGreaterThan(afterFirstOp[0]);

    // The OAuth user can use its catalog, but it must not have admin access to metastore grants.
    ApiClient client = uc.createApiClient();
    assertThat(new CatalogsApi(client).getCatalog(uc.catalogName(), false).getOwner())
        .isEqualTo(MockOAuthBroker.SUBJECT);
    UpdatePermissions grantRequest =
        new UpdatePermissions()
            .addChangesItem(
                new PermissionsChange()
                    .principal(MockOAuthBroker.SUBJECT)
                    .add(List.of(Privilege.CREATE_CATALOG)));
    assertThatThrownBy(
            () -> new GrantsApi(client).update(SecurableType.METASTORE, "metastore", grantRequest))
        .isInstanceOfSatisfying(
            ApiException.class,
            error -> {
              assertThat(error.getCode()).isEqualTo(403);
              assertThat(error.getResponseBody()).contains("PERMISSION_DENIED", "Access denied.");
            });

    assertThat(awaitRejection(frozenCatalogs, uc.catalogName(), expiresAt).getCode())
        .as("UC rejects the frozen token once it has expired")
        .isEqualTo(401);
    CatalogsApi freshCatalogs = new CatalogsApi(uc.createApiClient());
    assertThat(freshCatalogs.getCatalogWithHttpInfo(uc.catalogName(), false).getStatusCode())
        .as("a renewing OAuth client still succeeds after the frozen token expired")
        .isEqualTo(200);
  }

  /**
   * Waits until {@code expiresAt}, then polls {@code getCatalog} until UC rejects the call or
   * {@link #EXPIRY_REJECTION_GRACE} past {@code expiresAt} elapses. Returns the rejection.
   */
  private static ApiException awaitRejection(
      CatalogsApi catalogs, String catalogName, Instant expiresAt) throws InterruptedException {
    Instant deadline = expiresAt.plus(EXPIRY_REJECTION_GRACE);
    long untilExpiry = Duration.between(Instant.now(), expiresAt).toMillis();
    if (untilExpiry > 0) {
      Thread.sleep(untilExpiry);
    }
    while (true) {
      try {
        catalogs.getCatalog(catalogName, false);
      } catch (ApiException e) {
        return e;
      }
      if (Instant.now().isAfter(deadline)) {
        throw new AssertionError(
            "UC still accepted the access token " + EXPIRY_REJECTION_GRACE + " after its exp");
      }
      Thread.sleep(250);
    }
  }
}
