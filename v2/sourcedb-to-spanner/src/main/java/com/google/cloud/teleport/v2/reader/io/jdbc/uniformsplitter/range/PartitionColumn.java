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
package com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range;

import static com.google.cloud.teleport.v2.reader.io.jdbc.JdbcCommonConstants.BIT_TYPE;

import com.google.auto.value.AutoValue;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.stringmapper.CollationReference;
import com.google.common.base.Preconditions;
import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Duration;
import javax.annotation.Nullable;

/** Details about a partition column. */
@AutoValue
public abstract class PartitionColumn implements Serializable {

  /**
   * @return name of the column.
   */
  public abstract String columnName();

  /**
   * @return class of the column.
   */
  public abstract Class columnClass();

  @Nullable
  public abstract BigDecimal decimalStepSize();

  /**
   * String Collation. Must be set for if {@link PartitionColumn#columnClass()} is {@link String}
   * and must not be set otherwise. Defaults to null.
   *
   * @return string collation for this column if it's a string column. Null otherwise.
   */
  @Nullable
  public abstract CollationReference stringCollation();

  /** Max Length of a string column. Defaults to null for non-string columns. */
  @Nullable
  public abstract Integer stringMaxLength();

  /** Numeric scale for floating point and decimal columns. Null for other columns. */
  @Nullable
  public abstract Integer numericScale();

  /** Precision of datetime columns. Defaults to null for non-datetime columns. */
  @Nullable
  public abstract Integer datetimePrecision();

  /** Original database column type name (e.g. 'uuid'). Defaults to empty string. */
  public abstract String columnTypeName();

  /**
   * Column name used by the boundaries of physical partition ranges (such as Oracle ROWID
   * partitions). It is not a real table column.
   */
  static final String PHYSICAL_PARTITION_COLUMN_NAME = "__PHYSICAL_PARTITION__";

  /** Column type name used by the boundaries of physical partition ranges. */
  static final String PHYSICAL_PARTITION_COLUMN_TYPE = "physical_partition";

  /**
   * Pseudo column for physical partition ranges whose bounds are physical row addresses. Values are
   * never split or compared in Java, so string collation metadata is not required.
   */
  static PartitionColumn physicalPartitionColumn() {
    return builder()
        .setColumnName(PHYSICAL_PARTITION_COLUMN_NAME)
        .setColumnClass(String.class)
        .setColumnTypeName(PHYSICAL_PARTITION_COLUMN_TYPE)
        .build();
  }

  /** True if this is the pseudo column of a physical partition range. */
  boolean isPhysicalPartitionColumn() {
    return PHYSICAL_PARTITION_COLUMN_TYPE.equals(columnTypeName())
        && PHYSICAL_PARTITION_COLUMN_NAME.equals(columnName());
  }

  public static Builder builder() {
    return new AutoValue_PartitionColumn.Builder()
        .setStringCollation(null)
        .setStringMaxLength(null)
        .setNumericScale(null)
        .setDecimalStepSize(null)
        .setDatetimePrecision(null);
  }

  public abstract Builder toBuilder();

  @AutoValue.Builder
  public abstract static class Builder {

    public abstract Builder setColumnName(String value);

    public abstract Builder setColumnClass(Class value);

    public abstract Builder setStringCollation(CollationReference value);

    public abstract Builder setStringMaxLength(Integer value);

    public abstract Builder setNumericScale(Integer value);

    public abstract Builder setDecimalStepSize(BigDecimal value);

    public abstract Builder setDatetimePrecision(Integer value);

    public abstract Builder setColumnTypeName(String value);

    abstract PartitionColumn autoBuild();

    public PartitionColumn build() {
      PartitionColumn partitionColumn = this.autoBuild();
      if (partitionColumn.isPhysicalPartitionColumn()) {
        return partitionColumn;
      }

      boolean isBit = BIT_TYPE.equalsIgnoreCase(partitionColumn.columnTypeName());

      Preconditions.checkState(
          (partitionColumn.columnClass() == String.class
                  && (partitionColumn.stringCollation() != null || isBit)
                  && (partitionColumn.stringMaxLength() != null || isBit))
              || (partitionColumn.columnClass() != String.class
                  && partitionColumn.stringCollation() == null
                  && partitionColumn.stringMaxLength() == null),
          "String columns must specify collation, and non string columns must not specify"
              + " collation. PartitionColum = "
              + partitionColumn);
      Preconditions.checkState(
          (partitionColumn.columnClass() == BigDecimal.class
                  && partitionColumn.numericScale() != null)
              || (partitionColumn.columnClass() != BigDecimal.class),
          "Decimal columns must specify numeric scale. PartitionColumn = " + partitionColumn);
      Preconditions.checkState(
          ((partitionColumn.columnClass() == Float.class
                      || partitionColumn.columnClass() == Double.class)
                  && partitionColumn.decimalStepSize() != null)
              || (partitionColumn.columnClass() != Float.class
                  && partitionColumn.columnClass() != Double.class),
          "Float and double columns must specify decimalStepSize. PartitionColum = "
              + partitionColumn);
      Preconditions.checkState(
          (partitionColumn.columnClass() == Duration.class
                  && partitionColumn.datetimePrecision() != null)
              || partitionColumn.columnClass() != Duration.class,
          "Time/Duration columns must specify precision. PartitionColum = " + partitionColumn);
      return partitionColumn;
    }
  }
}
