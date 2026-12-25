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
package com.google.cloud.teleport.v2.templates.source.neptune;

import java.io.IOException;
import java.io.Serializable;
import java.util.Objects;
import org.apache.beam.sdk.io.UnboundedSource;

/** Checkpoint mark for {@link NeptuneStreamUnboundedSource} storing the last committed position. */
public class NeptuneStreamCheckpointMark implements UnboundedSource.CheckpointMark, Serializable {

  private final Long lastCommitNum;
  private final Long lastOpNum;
  private final boolean hasPosition;

  public NeptuneStreamCheckpointMark(Long lastCommitNum, Long lastOpNum, boolean hasPosition) {
    this.lastCommitNum = lastCommitNum;
    this.lastOpNum = lastOpNum;
    this.hasPosition = hasPosition;
  }

  public static NeptuneStreamCheckpointMark empty() {
    return new NeptuneStreamCheckpointMark(null, null, false);
  }

  public Long getLastCommitNum() {
    return lastCommitNum;
  }

  public Long getLastOpNum() {
    return lastOpNum;
  }

  public boolean hasPosition() {
    return hasPosition;
  }

  @Override
  public void finalizeCheckpoint() throws IOException {
    // Cursor is persisted by Beam's runner state; Neptune Streams is stateless on the server side.
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof NeptuneStreamCheckpointMark)) {
      return false;
    }
    NeptuneStreamCheckpointMark that = (NeptuneStreamCheckpointMark) o;
    return hasPosition == that.hasPosition
        && Objects.equals(lastCommitNum, that.lastCommitNum)
        && Objects.equals(lastOpNum, that.lastOpNum);
  }

  @Override
  public int hashCode() {
    return Objects.hash(lastCommitNum, lastOpNum, hasPosition);
  }

  @Override
  public String toString() {
    return "NeptuneStreamCheckpointMark{"
        + "lastCommitNum="
        + lastCommitNum
        + ", lastOpNum="
        + lastOpNum
        + ", hasPosition="
        + hasPosition
        + '}';
  }
}
