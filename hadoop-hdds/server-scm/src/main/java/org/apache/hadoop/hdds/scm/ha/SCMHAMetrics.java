/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hadoop.hdds.scm.ha;

import com.google.common.annotations.VisibleForTesting;
import java.util.function.BooleanSupplier;
import org.apache.hadoop.metrics2.MetricsCollector;
import org.apache.hadoop.metrics2.MetricsInfo;
import org.apache.hadoop.metrics2.MetricsRecordBuilder;
import org.apache.hadoop.metrics2.MetricsSource;
import org.apache.hadoop.metrics2.annotation.Metrics;
import org.apache.hadoop.metrics2.lib.DefaultMetricsSystem;
import org.apache.hadoop.metrics2.lib.Interns;
import org.apache.hadoop.ozone.OzoneConsts;

/**
 * SCM HA metrics.
 */
@Metrics(about = "SCM HA metrics", context = OzoneConsts.OZONE)
public final class SCMHAMetrics implements MetricsSource {

  private static final String SOURCE_NAME = SCMHAMetrics.class.getSimpleName();
  private final String currNodeId;
  private final BooleanSupplier isLeader;

  private SCMHAMetrics(String currNodeId, BooleanSupplier isLeader) {
    this.currNodeId = currNodeId;
    this.isLeader = isLeader;
  }

  /**
   * Creates and registers the SCMHAMetrics instance, replacing any registered before: the SCMs of a mini cluster share
   * the metrics system.
   * @param isLeader whether the SCM is the leader, read whenever the metrics are collected
   * @return SCMHAMetrics
   */
  public static synchronized SCMHAMetrics create(String nodeId, BooleanSupplier isLeader) {
    unRegister();
    SCMHAMetrics metrics = new SCMHAMetrics(nodeId, isLeader);
    return DefaultMetricsSystem.instance()
        .register(SOURCE_NAME, "SCM HA metrics", metrics);
  }

  /**
   * Unregisters the metrics instance.
   */
  public static synchronized void unRegister() {
    DefaultMetricsSystem.instance().unregisterSource(SOURCE_NAME);
  }

  @Override
  public void getMetrics(MetricsCollector collector, boolean all) {
    final int state = getSCMHAMetricsInfoLeaderState();
    MetricsRecordBuilder recordBuilder = collector.addRecord(SOURCE_NAME);
    recordBuilder
        .tag(SCMHAMetricsInfo.NODE_ID, currNodeId)
        .addGauge(SCMHAMetricsInfo.SCM_MANAGER_HA_LEADER_STATE, state);
    recordBuilder.endRecord();
  }

  @VisibleForTesting
  public String getSCMHAMetricsInfoNodeId() {
    return currNodeId;
  }

  /** @return the current node state: 1 leader, 0 follower. */
  @VisibleForTesting
  public int getSCMHAMetricsInfoLeaderState() {
    return isLeader.getAsBoolean() ? 1 : 0;
  }

  /**
   * Metrics info.
   */
  private static final class SCMHAMetricsInfo {

    private static final MetricsInfo SCM_MANAGER_HA_LEADER_STATE =
        Interns.info("SCMHALeaderState", "Leader active " +
            "state of SCM node (1 leader, 0 follower");
    private static final MetricsInfo NODE_ID = Interns.info("NodeId",
        "SCM node Id");
  }
}
