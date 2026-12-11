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
package com.google.cloud.teleport.v2.source.neptune;

import com.google.auto.value.AutoValue;
import com.google.cloud.teleport.v2.reader.io.schema.SourceTableSchema;
import java.io.Serializable;
import javax.annotation.Nullable;

/**
 * Describes how a logical Neptune Property Graph table (vertex label or edge label) maps to a
 * static {@link SourceTableSchema} and {@code neptune-export} CSV file pattern in the hybrid schema
 * model.
 */
@AutoValue
public abstract class NeptuneTableSpec implements Serializable {

  /** Whether this logical table reads Neptune vertices or directed edges. */
  public enum EntityKind {
    VERTEX,
    EDGE
  }

  public abstract String sourceTableName();

  public abstract EntityKind entityKind();

  public abstract String csvFileGlob();

  public abstract String idColumnName();

  @Nullable
  public abstract String fromIdColumnName();

  @Nullable
  public abstract String toIdColumnName();

  @Nullable
  public abstract String labelColumnName();

  @Nullable
  public abstract String overflowPropertiesColumnName();

  public abstract boolean matchAllLabels();

  public abstract boolean lowercaseLabels();

  public abstract boolean lowercaseOverflowPropertyKeys();

  public abstract SourceTableSchema sourceTableSchema();

  public static Builder builder() {
    return new AutoValue_NeptuneTableSpec.Builder()
        .setMatchAllLabels(false)
        .setLowercaseLabels(false)
        .setLowercaseOverflowPropertyKeys(false);
  }

  @AutoValue.Builder
  public abstract static class Builder {

    public abstract Builder setSourceTableName(String value);

    public abstract Builder setEntityKind(EntityKind value);

    public abstract Builder setCsvFileGlob(String value);

    public abstract Builder setIdColumnName(String value);

    public abstract Builder setFromIdColumnName(@Nullable String value);

    public abstract Builder setToIdColumnName(@Nullable String value);

    public abstract Builder setLabelColumnName(@Nullable String value);

    public abstract Builder setOverflowPropertiesColumnName(@Nullable String value);

    public abstract Builder setMatchAllLabels(boolean value);

    public abstract Builder setLowercaseLabels(boolean value);

    public abstract Builder setLowercaseOverflowPropertyKeys(boolean value);

    public abstract Builder setSourceTableSchema(SourceTableSchema value);

    public abstract NeptuneTableSpec build();
  }
}
