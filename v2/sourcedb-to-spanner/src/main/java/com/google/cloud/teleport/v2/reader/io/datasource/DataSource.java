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
package com.google.cloud.teleport.v2.reader.io.datasource;

import com.google.auto.value.AutoOneOf;
import com.google.cloud.teleport.v2.source.cassandra.reader.io.cassandra.iowrapper.CassandraDataSource;
import com.google.cloud.teleport.v2.source.neptune.NeptuneDataSource;

@AutoOneOf(DataSource.Kind.class)
public abstract class DataSource {
  public enum Kind {
    JDBC,
    CASSANDRA,
    NEPTUNE
  };

  public abstract Kind getKind();

  public abstract javax.sql.DataSource jdbc();

  public abstract CassandraDataSource cassandra();

  public abstract NeptuneDataSource neptune();

  public static DataSource ofJdbc(javax.sql.DataSource dataSource) {
    return AutoOneOf_DataSource.jdbc(dataSource);
  }

  public static DataSource ofCassandra(CassandraDataSource dataSource) {
    return AutoOneOf_DataSource.cassandra(dataSource);
  }

  public static DataSource ofNeptune(NeptuneDataSource dataSource) {
    return AutoOneOf_DataSource.neptune(dataSource);
  }
}
