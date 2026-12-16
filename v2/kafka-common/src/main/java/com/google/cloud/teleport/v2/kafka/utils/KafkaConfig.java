/*
 * Copyright (C) 2024 Google LLC
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not
 * use this file except in compliance with the License. You may obtain a copy of
 * the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations under
 * the License.
 */
package com.google.cloud.teleport.v2.kafka.utils;

import com.google.cloud.teleport.v2.kafka.options.KafkaReadOptions;
import com.google.cloud.teleport.v2.kafka.options.KafkaWriteOptions;
import com.google.cloud.teleport.v2.kafka.options.SchemaRegistryOptions;
import com.google.cloud.teleport.v2.kafka.values.KafkaAuthenticationMethod;
import com.google.cloud.teleport.v2.utils.SecretManagerUtils;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClientConfig;
import java.util.HashMap;
import java.util.Map;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.config.SslConfigs;

/**
 * The {@link KafkaConfig} is a utility class for constructing properties for Kafka consumers and
 * producers.
 */
public class KafkaConfig {
  private static final String SCHEMA_REGISTRY_PREFIX = "schema.registry.";
  private static final String MANAGED_SCHEMA_REGISTRY_URL_PREFIX =
      "https://managedkafka.googleapis.com/";

  public static Map<String, Object> fromReadOptions(KafkaReadOptions options) {
    checkManagedKafkaServers(
        options.getKafkaReadAuthenticationMode(),
        options.getReadBootstrapServerAndTopic(),
        options.getKafkaReadValidateManagedKafkaEndpoints(),
        "kafkaReadValidateManagedKafkaEndpoints");
    Map<String, Object> properties =
        from(
            options.getKafkaReadAuthenticationMode(),
            options.getKafkaReadKeystoreLocation(),
            options.getKafkaReadTruststoreLocation(),
            options.getKafkaReadTruststorePasswordSecretId(),
            options.getKafkaReadKeystorePasswordSecretId(),
            options.getKafkaReadKeyPasswordSecretId(),
            options.getKafkaReadUsernameSecretId(),
            options.getKafkaReadPasswordSecretId(),
            options.getKafkaReadSaslScramUsernameSecretId(),
            options.getKafkaReadSaslScramPasswordSecretId(),
            options.getKafkaReadSaslScramTruststoreLocation(),
            options.getKafkaReadSaslScramTruststorePasswordSecretId());

    properties.putAll(KafkaCommonUtils.configureKafkaOffsetCommit(options));

    return properties;
  }

  public static Map<String, Object> fromWriteOptions(KafkaWriteOptions options) {
    checkManagedKafkaServers(
        options.getKafkaWriteAuthenticationMethod(),
        options.getWriteBootstrapServerAndTopic(),
        options.getKafkaWriteValidateManagedKafkaEndpoints(),
        "kafkaWriteValidateManagedKafkaEndpoints");
    return from(
        options.getKafkaWriteAuthenticationMethod(),
        options.getKafkaWriteKeystoreLocation(),
        options.getKafkaWriteTruststoreLocation(),
        options.getKafkaWriteTruststorePasswordSecretId(),
        options.getKafkaWriteKeystorePasswordSecretId(),
        options.getKafkaWriteKeyPasswordSecretId(),
        options.getKafkaWriteUsernameSecretId(),
        options.getKafkaWritePasswordSecretId(),
        options.getKafkaReadSaslScramUsernameSecretId(),
        options.getKafkaReadSaslScramPasswordSecretId(),
        options.getKafkaReadSaslScramTruststoreLocation(),
        options.getKafkaReadSaslScramTruststorePasswordSecretId());
  }

  public static Map<String, Object> fromSchemaRegistryOptions(SchemaRegistryOptions options) {
    Map<String, Object> properties = new HashMap<>();
    if (options.getSchemaRegistryAuthenticationMode() == null
        || options.getSchemaRegistryAuthenticationMode().equals(KafkaAuthenticationMethod.NONE)) {
      return properties;
    }

    if (options.getSchemaRegistryAuthenticationMode().equals(KafkaAuthenticationMethod.TLS)) {
      if (options.getSchemaRegistryKeystoreLocation() == null) {
        createIllegalArgumentException("TLS", "SchemaRegistryKeystoreLocation");
      }
      properties.put(
          SCHEMA_REGISTRY_PREFIX + SslConfigs.SSL_KEYSTORE_LOCATION_CONFIG,
          options.getSchemaRegistryKeystoreLocation());

      if (options.getSchemaRegistryTruststoreLocation() == null) {
        createIllegalArgumentException("TLS", "SchemaRegistryTruststoreLocation");
      }
      properties.put(
          SCHEMA_REGISTRY_PREFIX + SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG,
          options.getSchemaRegistryTruststoreLocation());

      if (options.getSchemaRegistryTruststorePasswordSecretId() == null) {
        createIllegalArgumentException("TLS", "SchemaRegistryTruststorePasswordSecretId");
      }
      properties.put(
          SCHEMA_REGISTRY_PREFIX + SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG,
          FileAwareFactoryFn.SECRET_MANAGER_VALUE_PREFIX
              + options.getSchemaRegistryTruststorePasswordSecretId());

      if (options.getSchemaRegistryKeystorePasswordSecretId() == null) {
        createIllegalArgumentException("TLS", "SchemaRegistryKeystorePasswordSecretId");
      }
      properties.put(
          SCHEMA_REGISTRY_PREFIX + SslConfigs.SSL_KEYSTORE_PASSWORD_CONFIG,
          FileAwareFactoryFn.SECRET_MANAGER_VALUE_PREFIX
              + options.getSchemaRegistryKeystorePasswordSecretId());

      if (options.getSchemaRegistryKeyPasswordSecretId() == null) {
        createIllegalArgumentException("TLS", "SchemaRegistryKeyPasswordSecretId");
      }
      properties.put(
          SCHEMA_REGISTRY_PREFIX + SslConfigs.SSL_KEY_PASSWORD_CONFIG,
          FileAwareFactoryFn.SECRET_MANAGER_VALUE_PREFIX
              + options.getSchemaRegistryKeyPasswordSecretId());

      properties.put(SslConfigs.SSL_ENDPOINT_IDENTIFICATION_ALGORITHM_CONFIG, "");
    } else if (options
        .getSchemaRegistryAuthenticationMode()
        .equals(KafkaAuthenticationMethod.OAUTH)) {
      properties.put(
          SCHEMA_REGISTRY_PREFIX + SchemaRegistryClientConfig.BEARER_AUTH_CREDENTIALS_SOURCE,
          "OAUTHBEARER");

      if (options.getSchemaRegistryOauthTokenEndpointUrl() == null) {
        createIllegalArgumentException("OAUTH", "SchemaRegistryOauthTokenEndpointUrl");
      }
      properties.put(
          SCHEMA_REGISTRY_PREFIX + SchemaRegistryClientConfig.BEARER_AUTH_ISSUER_ENDPOINT_URL,
          options.getSchemaRegistryOauthTokenEndpointUrl());

      if (options.getSchemaRegistryOauthClientId() == null) {
        createIllegalArgumentException("OAUTH", "SchemaRegistryOauthClientId");
      }
      properties.put(
          SCHEMA_REGISTRY_PREFIX + SchemaRegistryClientConfig.BEARER_AUTH_CLIENT_ID,
          options.getSchemaRegistryOauthClientId());

      if (options.getSchemaRegistryOauthClientSecretId() == null) {
        createIllegalArgumentException("OAUTH", "SchemaRegistryOauthClientSecretId");
      }
      properties.put(
          SCHEMA_REGISTRY_PREFIX + SchemaRegistryClientConfig.BEARER_AUTH_CLIENT_SECRET,
          SecretManagerUtils.getSecret(options.getSchemaRegistryOauthClientSecretId()));

      if (options.getSchemaRegistryOauthScope() != null) {
        properties.put(
            SCHEMA_REGISTRY_PREFIX + SchemaRegistryClientConfig.BEARER_AUTH_SCOPE,
            options.getSchemaRegistryOauthScope());
      }
    } else if (options
        .getSchemaRegistryAuthenticationMode()
        .equals(KafkaAuthenticationMethod.APPLICATION_DEFAULT_CREDENTIALS)) {
      String url = options.getSchemaRegistryConnectionUrl();
      // Required even when the endpoint check is turned off.
      if (url == null || !url.startsWith("https://")) {
        throw new IllegalArgumentException(
            "APPLICATION_DEFAULT_CREDENTIALS Schema Registry authentication requires an https://"
                + " Schema Registry URL.");
      }
      // The source endpoint check also covers the Schema Registry.
      Boolean validate =
          options.as(KafkaReadOptions.class).getKafkaReadValidateManagedKafkaEndpoints();
      if (!Boolean.FALSE.equals(validate) && !url.startsWith(MANAGED_SCHEMA_REGISTRY_URL_PREFIX)) {
        throw new IllegalArgumentException(
            "APPLICATION_DEFAULT_CREDENTIALS Schema Registry authentication is only supported for"
                + " Google Cloud Managed Service for Apache Kafka schema registries ("
                + MANAGED_SCHEMA_REGISTRY_URL_PREFIX
                + "...). Set kafkaReadValidateManagedKafkaEndpoints=false to turn off this"
                + " check.");
      }
      properties.put(SchemaRegistryClientConfig.BEARER_AUTH_CREDENTIALS_SOURCE, (Object) "CUSTOM");
      properties.put(
          SchemaRegistryClientConfig.BEARER_AUTH_CUSTOM_PROVIDER_CLASS,
          (Object) "com.google.cloud.hosted.kafka.auth.GcpBearerAuthCredentialProvider");
    }
    return properties;
  }

  private static Map<String, Object> from(
      String authMode,
      String keystoreLocation,
      String truststoreLocation,
      String truststorePasswordSecretId,
      String keystorePasswordSecretId,
      String keyPasswordSecretId,
      String usernameSecretId,
      String passwordSecretId,
      String scramUsernameSecretId,
      String scramPasswordSecretId,
      String scramTruststoreLocation,
      String scramTruststorePasswordSecretId) {
    Map<String, Object> properties = new HashMap<>();
    if (authMode == null || authMode.equals(KafkaAuthenticationMethod.NONE)) {
      return properties;
    }

    if (authMode.equals(KafkaAuthenticationMethod.TLS)) {
      properties.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SSL");
      properties.put(SslConfigs.SSL_KEYSTORE_LOCATION_CONFIG, keystoreLocation);
      properties.put(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, truststoreLocation);
      properties.put(
          SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG,
          FileAwareFactoryFn.SECRET_MANAGER_VALUE_PREFIX + truststorePasswordSecretId);
      properties.put(
          SslConfigs.SSL_KEYSTORE_PASSWORD_CONFIG,
          FileAwareFactoryFn.SECRET_MANAGER_VALUE_PREFIX + keystorePasswordSecretId);
      properties.put(
          SslConfigs.SSL_KEY_PASSWORD_CONFIG,
          FileAwareFactoryFn.SECRET_MANAGER_VALUE_PREFIX + keyPasswordSecretId);
      properties.put(SslConfigs.SSL_ENDPOINT_IDENTIFICATION_ALGORITHM_CONFIG, "");
    } else if (authMode.equals(KafkaAuthenticationMethod.SASL_PLAIN)) {
      properties.put(SaslConfigs.SASL_MECHANISM, "PLAIN");
      properties.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_SSL");
      properties.put(
          SaslConfigs.SASL_JAAS_CONFIG,
          "org.apache.kafka.common.security.plain.PlainLoginModule required"
              + " username=\'"
              + SecretManagerUtils.getSecret(usernameSecretId)
              + "\'"
              + " password=\'"
              + SecretManagerUtils.getSecret(passwordSecretId)
              + "\';");
    } else if (authMode.equals(KafkaAuthenticationMethod.SASL_SCRAM_512)) {
      properties.put(SaslConfigs.SASL_MECHANISM, "SCRAM-SHA-512");
      properties.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_SSL");
      properties.put(
          SaslConfigs.SASL_JAAS_CONFIG,
          "org.apache.kafka.common.security.scram.ScramLoginModule required"
              + " username=\'"
              + SecretManagerUtils.getSecret(scramUsernameSecretId)
              + "\'"
              + " password=\'"
              + SecretManagerUtils.getSecret(scramPasswordSecretId)
              + "\';");
      properties.put(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, scramTruststoreLocation);
      properties.put(
          SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG,
          FileAwareFactoryFn.SECRET_MANAGER_VALUE_PREFIX + scramTruststorePasswordSecretId);
    } else if (authMode.equals(KafkaAuthenticationMethod.APPLICATION_DEFAULT_CREDENTIALS)) {
      properties.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_SSL");
      properties.put(SaslConfigs.SASL_MECHANISM, "OAUTHBEARER");
      properties.put(
          SaslConfigs.SASL_LOGIN_CALLBACK_HANDLER_CLASS,
          "com.google.cloud.teleport.v2.kafka.auth.GcpLoginCallbackHandler");
      properties.put(
          SaslConfigs.SASL_JAAS_CONFIG,
          "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required;");
    } else {
      throw new RuntimeException("Authentication method not supported: " + authMode);
    }
    return properties;
  }

  /**
   * Throws {@link IllegalArgumentException} if {@code authMode} is APPLICATION_DEFAULT_CREDENTIALS,
   * {@code validate} is not false, and any bootstrap server in {@code bootstrapServerAndTopic} is
   * not a Google Cloud Managed Service for Apache Kafka bootstrap server. {@code parameterName} is
   * the template parameter that turns the check off.
   */
  private static void checkManagedKafkaServers(
      String authMode, String bootstrapServerAndTopic, Boolean validate, String parameterName) {
    if (!KafkaAuthenticationMethod.APPLICATION_DEFAULT_CREDENTIALS.equals(authMode)
        || Boolean.FALSE.equals(validate)
        || bootstrapServerAndTopic == null) {
      return;
    }
    // Resolve the servers the same way the templates do; the project argument is not used.
    String servers =
        KafkaTopicUtils.getBootstrapServerAndTopic(bootstrapServerAndTopic, null).get(0);
    for (String server : servers.split(",")) {
      if (!KafkaTopicUtils.isManagedKafkaBootstrapServer(server)) {
        throw new IllegalArgumentException(
            "APPLICATION_DEFAULT_CREDENTIALS authentication is only supported for Google Cloud"
                + " Managed Service for Apache Kafka bootstrap servers"
                + " (*.managedkafka.s.cloud.goog or bootstrap.<cluster>.<region>.managedkafka"
                + ".<project>.cloud.goog), got: "
                + server
                + ". Set "
                + parameterName
                + "=false to turn off this check.");
      }
    }
  }

  public static void createIllegalArgumentException(
      String authenticationMethodName, String parameterName) {
    throw new IllegalArgumentException(
        parameterName
            + " is required when using "
            + authenticationMethodName
            + " for Schema Registry authentication.");
  }
}
