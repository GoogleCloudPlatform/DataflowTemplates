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
package com.google.cloud.teleport.v2.templates;

import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.cloud.teleport.v2.kafka.values.KafkaTemplateParameters.MessageFormatConstants;
import com.google.cloud.teleport.v2.kafka.values.KafkaTemplateParameters.SchemaFormat;
import com.google.cloud.teleport.v2.options.KafkaToBigQueryFlexOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.junit.Test;

/** Test cases for the {@link KafkaToBigQueryFlex} class. */
public class KafkaToBigQueryFlexTest {

  /**
   * Tests that a SINGLE_SCHEMA_FILE configuration without an output table is rejected with a
   * message that names the missing parameter.
   */
  @Test
  public void testSingleSchemaFileWithoutOutputTableSpecFails() {
    KafkaToBigQueryFlexOptions options =
        PipelineOptionsFactory.create().as(KafkaToBigQueryFlexOptions.class);
    options.setMessageFormat(MessageFormatConstants.AVRO_CONFLUENT_WIRE_FORMAT);
    options.setSchemaFormat(SchemaFormat.SINGLE_SCHEMA_FILE);
    options.setConfluentAvroSchemaPath("gs://bucket/schema.avsc");

    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            // The options are validated before the input collection is used.
            () -> KafkaToBigQueryFlex.processKafkaRecords(null, options));

    assertTrue(exception.getMessage().contains("outputTableSpec"));
  }
}
