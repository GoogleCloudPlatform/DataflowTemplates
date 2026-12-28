/*
 * Copyright (C) 2026 Google LLC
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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

import com.google.cloud.teleport.v2.kafka.options.KafkaReadOptions;
import com.google.cloud.teleport.v2.kafka.options.KafkaWriteOptions;
import com.google.cloud.teleport.v2.kafka.options.SchemaRegistryOptions;
import com.google.cloud.teleport.v2.kafka.values.KafkaAuthenticationMethod;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClientConfig;
import java.util.Arrays;
import java.util.Collection;
import java.util.Map;
import java.util.function.Supplier;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.junit.Test;
import org.junit.experimental.runners.Enclosed;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameter;
import org.junit.runners.Parameterized.Parameters;

/** Tests for {@link KafkaConfig}. */
@RunWith(Enclosed.class)
public class KafkaConfigTest {

  private static final String ADC = KafkaAuthenticationMethod.APPLICATION_DEFAULT_CREDENTIALS;
  private static final String NONE = KafkaAuthenticationMethod.NONE;
  private static final String GMK_SERVER =
      "bootstrap-nol2mecj8p94jhx2ge2rg54579a.c0aad26f.europe-west1.managedkafka.s.cloud.goog:9092";
  private static final String GMK_LEGACY_SERVER =
      "bootstrap.c1.us-central1.managedkafka.my-proj.cloud.goog:9092";
  private static final String GMK_SCHEMA_REGISTRY =
      "https://managedkafka.googleapis.com/v1/projects/p/locations/l/schemaRegistries/r";

  /** Bootstrap server checks for read and write options. */
  @RunWith(Parameterized.class)
  public static class BootstrapServers {

    @Parameters(name = "{0} {1} validate={2} accepted={3}")
    public static Collection<Object[]> data() {
      return Arrays.asList(
          new Object[][] {
            {ADC, "kafka.example.com:9093;orders", true, false},
            {ADC, GMK_SERVER + ",kafka.example.com:9093;orders", true, false},
            {ADC, "projects/my-proj/locations/us-central1/clusters/c1/topics/orders", true, true},
            {
              ADC,
              "projects/example.com:my-proj/locations/us-central1/clusters/c1/topics/orders",
              true,
              true
            },
            {ADC, GMK_SERVER + ";orders", true, true},
            {ADC, GMK_LEGACY_SERVER + ";orders", true, true},
            {
              ADC,
              "bootstrap-abc.c0aad26f.europe-west1.managedkafka.s.cloud.goog.example.com:9092;t",
              true,
              false
            },
            {
              ADC,
              "bootstrap.c1.us-central1.managedkafka.p.cloud.goog.example.com:9092;t",
              true,
              false
            },
            {ADC, "xbootstrap.c1.us-central1.managedkafka.p.cloud.goog:9092;t", true, false},
            {ADC, "BOOTSTRAP.C1.US-CENTRAL1.MANAGEDKAFKA.MY-PROJ.CLOUD.GOOG;t", true, true},
            {ADC, "BOOTSTRAP-ABC.C0AAD26F.EUROPE-WEST1.MANAGEDKAFKA.S.CLOUD.GOOG;t", true, true},
            {ADC, GMK_SERVER + " , " + GMK_SERVER + ";t", true, true},
            {ADC, "kafka.example.com:9093;orders", false, true},
            {NONE, "kafka.example.com:9093;orders", true, true},
          });
    }

    @Parameter(0)
    public String authMode;

    @Parameter(1)
    public String bootstrapServerAndTopic;

    @Parameter(2)
    public boolean validate;

    @Parameter(3)
    public boolean accepted;

    @Test
    public void fromReadOptions() {
      KafkaReadOptions options = PipelineOptionsFactory.as(KafkaReadOptions.class);
      options.setKafkaReadAuthenticationMode(authMode);
      options.setReadBootstrapServerAndTopic(bootstrapServerAndTopic);
      options.setKafkaReadValidateManagedKafkaEndpoints(validate);
      assertAcceptedOrRejected(() -> KafkaConfig.fromReadOptions(options));
    }

    @Test
    public void fromWriteOptions() {
      KafkaWriteOptions options = PipelineOptionsFactory.as(KafkaWriteOptions.class);
      options.setKafkaWriteAuthenticationMethod(authMode);
      options.setWriteBootstrapServerAndTopic(bootstrapServerAndTopic);
      options.setKafkaWriteValidateManagedKafkaEndpoints(validate);
      assertAcceptedOrRejected(() -> KafkaConfig.fromWriteOptions(options));
    }

    private void assertAcceptedOrRejected(Supplier<Map<String, Object>> config) {
      if (accepted) {
        assertEquals(
            ADC.equals(authMode), config.get().containsKey("sasl.login.callback.handler.class"));
      } else {
        assertThrows(IllegalArgumentException.class, config::get);
      }
    }
  }

  /** Schema Registry checks; {@code expectedSource} null means the options are rejected. */
  @RunWith(Parameterized.class)
  public static class SchemaRegistry {

    @Parameters(name = "{0} {1} validate={2} source={3}")
    public static Collection<Object[]> data() {
      return Arrays.asList(
          new Object[][] {
            {ADC, GMK_SCHEMA_REGISTRY.replace("https://", "http://"), true, null},
            {ADC, "https://schema-registry.example.com:8081", true, null},
            {ADC, "http://schema-registry.example.com:8081", false, null},
            {ADC, GMK_SCHEMA_REGISTRY, true, "CUSTOM"},
            {ADC, "https://schema-registry.example.com:8081", false, "CUSTOM"},
            {NONE, "http://schema-registry.example.com:8081", true, ""},
          });
    }

    @Parameter(0)
    public String authMode;

    @Parameter(1)
    public String url;

    @Parameter(2)
    public boolean validate;

    @Parameter(3)
    public String expectedSource;

    @Test
    public void fromSchemaRegistryOptions() {
      SchemaRegistryOptions options = PipelineOptionsFactory.as(SchemaRegistryOptions.class);
      options.setSchemaRegistryAuthenticationMode(authMode);
      options.setSchemaRegistryConnectionUrl(url);
      options.as(KafkaReadOptions.class).setKafkaReadValidateManagedKafkaEndpoints(validate);
      if (expectedSource == null) {
        assertThrows(
            IllegalArgumentException.class, () -> KafkaConfig.fromSchemaRegistryOptions(options));
      } else {
        Map<String, Object> config = KafkaConfig.fromSchemaRegistryOptions(options);
        assertEquals(
            expectedSource,
            config.getOrDefault(SchemaRegistryClientConfig.BEARER_AUTH_CREDENTIALS_SOURCE, ""));
      }
    }
  }
}
