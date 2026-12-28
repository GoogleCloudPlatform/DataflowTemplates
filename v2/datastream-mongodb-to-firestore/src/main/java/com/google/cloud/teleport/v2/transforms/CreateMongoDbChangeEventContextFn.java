/*
 * Copyright (C) 2025 Google LLC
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
package com.google.cloud.teleport.v2.transforms;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.cloud.teleport.v2.templates.datastream.MongoDbChangeEventContext;
import com.google.cloud.teleport.v2.values.FailsafeElement;
import com.google.common.base.Strings;
import com.google.common.base.Throwables;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.values.TupleTag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** DoFn that creates MongoDbChangeEventContext objects from FailsafeElements. */
public class CreateMongoDbChangeEventContextFn
    extends DoFn<FailsafeElement<String, String>, MongoDbChangeEventContext> {

  private static final Logger LOG =
      LoggerFactory.getLogger(CreateMongoDbChangeEventContextFn.class);
  private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

  public static TupleTag<MongoDbChangeEventContext> successfulCreationTag =
      new TupleTag<>("successfulCreation");
  public static TupleTag<FailsafeElement<String, String>> failedCreationTag =
      new TupleTag<>("failedCreation");

  private final String shadowCollectionPrefix;
  private final String databaseCollection;
  private final Counter contextCreationFailures =
      Metrics.counter(CreateMongoDbChangeEventContextFn.class, "contextCreationFailures");

  /** Outputs only events from {@code databaseCollection} when it is not empty. */
  public CreateMongoDbChangeEventContextFn(
      String shadowCollectionPrefix, String databaseCollection) {
    this.shadowCollectionPrefix = shadowCollectionPrefix;
    this.databaseCollection = databaseCollection;
  }

  @ProcessElement
  public void processElement(ProcessContext context, MultiOutputReceiver out) {
    FailsafeElement<String, String> element = context.element();
    try {
      JsonNode jsonNode = OBJECT_MAPPER.readTree(element.getPayload());
      JsonNode originalNode = OBJECT_MAPPER.readTree(element.getOriginalPayload());
      MongoDbChangeEventContext changeEventContext =
          new MongoDbChangeEventContext(jsonNode, originalNode, shadowCollectionPrefix);
      if (!Strings.isNullOrEmpty(databaseCollection)
          && !databaseCollection.equals(changeEventContext.getDataCollection())) {
        return;
      }
      out.get(successfulCreationTag).output(changeEventContext);
    } catch (Exception e) {
      LOG.error("Error creating MongoDbChangeEventContext, exception: {}, element: {}", e, element);
      element.setErrorMessage(e.getMessage());
      element.setStacktrace(Throwables.getStackTraceAsString(e));
      out.get(failedCreationTag).output(element);
      contextCreationFailures.inc();
      LOG.info("Failed element sent to DLQ");
    }
  }
}
