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
package com.google.cloud.teleport.v2.transforms;

import static org.junit.Assert.assertEquals;

import java.util.Arrays;
import java.util.Collection;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameter;
import org.junit.runners.Parameterized.Parameters;

/** Unit tests for {@link Utils#redactConnectionUri}. */
@RunWith(Parameterized.class)
public class RedactConnectionUriTest {

  @Parameters(name = "{0}")
  public static Collection<Object[]> data() {
    return Arrays.asList(
        new Object[][] {
          {
            "mongodb with user and password",
            "mongodb://appuser:pass@host1:27017,host2:27017/db?authMechanism=SCRAM-SHA-256",
            "mongodb://host1:27017,host2:27017/db?authMechanism=SCRAM-SHA-256"
          },
          {
            "mongodb+srv with user and password",
            "mongodb+srv://appuser:pass@cluster.example.com/db",
            "mongodb+srv://cluster.example.com/db"
          },
          {"mongodb without path", "mongodb://appuser:pass@host", "mongodb://host"},
          {"raw slash in password", "mongodb://appuser:pa/ss@host/db", "mongodb://host/db"},
          {"raw at sign in password", "mongodb://appuser:pa@ss@host/db", "mongodb://host/db"},
          {
            "at sign in options",
            "mongodb://appuser:pass@host/db?appName=a@b",
            "mongodb://host/db?appName=a@b"
          },
          {
            "Regression guard: no user info",
            "mongodb://host:27017/db?authMechanism=MONGODB-OIDC",
            "mongodb://host:27017/db?authMechanism=MONGODB-OIDC"
          },
        });
  }

  @Parameter(0)
  public String name;

  @Parameter(1)
  public String uri;

  @Parameter(2)
  public String expected;

  @Test
  public void redactConnectionUri() {
    assertEquals(expected, Utils.redactConnectionUri(uri));
  }
}
