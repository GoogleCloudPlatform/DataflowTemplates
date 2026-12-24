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
package com.google.cloud.teleport.v2.spanner.testutils.sharedcontainers;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.testcontainers.containers.GenericContainer;

/** Tests for {@link SharedCassandraServer}, with mocked containers and sessions (no Docker). */
@RunWith(JUnit4.class)
public class SharedCassandraServerTest {

  @Test
  public void newContainer_exposesCqlPort() {
    GenericContainer<?> container = SharedCassandraServer.newContainer();

    assertThat(container.getDockerImageName()).isEqualTo("cassandra:4.1.0");
    assertThat(container.getExposedPorts()).containsExactly(9042);
    assertThat(container.getEnvMap()).containsEntry("CASSANDRA_DC", "datacenter1");
  }

  @Test
  public void start_returnsServerOnFirstSuccessfulStart() {
    GenericContainer<?> failing = mock(GenericContainer.class);
    doThrow(new RuntimeException("start failed")).when(failing).start();
    GenericContainer<?> working = mock(GenericContainer.class);
    when(working.getMappedPort(9042)).thenReturn(19042);
    List<GenericContainer<?>> containers = Arrays.asList(failing, working);
    int[] next = {0};

    SharedCassandraServer server = SharedCassandraServer.start(() -> containers.get(next[0]++));

    verify(failing).stop();
    verify(working).start();
    assertThat(server.getPort()).isEqualTo(19042);
    assertThat(server.getHost()).isNotEmpty();
  }

  @Test
  public void start_givesUpAfterThreeAttempts() {
    GenericContainer<?> container = mock(GenericContainer.class);
    doThrow(new RuntimeException("start failed")).when(container).start();
    doThrow(new RuntimeException("stop failed")).when(container).stop();

    IllegalStateException e =
        assertThrows(
            IllegalStateException.class, () -> SharedCassandraServer.start(() -> container));

    assertThat(e).hasMessageThat().contains("failed to start after 3 attempts");
    verify(container, times(3)).start();
  }

  @Test
  public void readUsage_countsTestKeyspacesAndClients() {
    GenericContainer<?> container = mock(GenericContainer.class);
    SharedCassandraServer server = SharedCassandraServer.start(() -> container);
    CqlSession session = mock(CqlSession.class);
    ResultSet keyspaces = mock(ResultSet.class);
    ResultSet clients = mock(ResultSet.class);
    List<Row> keyspaceRows =
        Arrays.asList(keyspaceRow("system"), keyspaceRow("system_auth"), keyspaceRow("test_ks"));
    when(keyspaces.iterator()).thenAnswer(invocation -> keyspaceRows.iterator());
    when(session.execute("SELECT keyspace_name FROM system_schema.keyspaces"))
        .thenReturn(keyspaces);
    when(clients.all()).thenReturn(Arrays.asList(mock(Row.class), mock(Row.class)));
    when(session.execute("SELECT * FROM system_views.clients")).thenReturn(clients);

    Map<String, String> usage = server.readUsage(session);

    assertThat(usage).containsEntry("keyspacesLeft", "1");
    assertThat(usage).containsEntry("keyspacesSeen", "1");
    assertThat(usage).containsEntry("peakKeyspaces", "1");
    // One of the two clients is the session reading the usage.
    assertThat(usage).containsEntry("currentConnections", "1");
    assertThat(usage).containsEntry("peakSampledConnections", "1");

    when(clients.all()).thenReturn(Collections.singletonList(mock(Row.class)));
    assertThat(server.readUsage(session)).containsEntry("peakSampledConnections", "1");
  }

  @Test
  public void logUsage_failureIsLogged() {
    GenericContainer<?> container = mock(GenericContainer.class);
    when(container.getHost()).thenReturn("localhost");
    when(container.getMappedPort(9042)).thenReturn(1);
    SharedCassandraServer server = SharedCassandraServer.start(() -> container);

    // Nothing listens on port 1, so the session cannot be opened; the failure is only logged.
    server.logUsage();
  }

  private static Row keyspaceRow(String name) {
    Row row = mock(Row.class);
    when(row.getString("keyspace_name")).thenReturn(name);
    return row;
  }
}
