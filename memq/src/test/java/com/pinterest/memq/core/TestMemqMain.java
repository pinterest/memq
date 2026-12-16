/**
 * Copyright 2026 Pinterest, Inc.
 * 
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 * 
 *    http://www.apache.org/licenses/LICENSE-2.0
 * 
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.pinterest.memq.core;

import static org.junit.Assert.assertNotNull;

import java.util.Map;

import org.junit.Test;

import com.codahale.metrics.MetricRegistry;
import com.pinterest.memq.core.clustering.MemqGovernor;

public class TestMemqMain {

  /**
   * initializeMetricsTransmitter starts one reporter per registry present at that moment and
   * never revisits the map, so any non-topic registry a component reuses later (the
   * governor's clustering counters) must already be in the map it receives.
   */
  @Test
  public void testMetricsRegistryMapPreCreatesReportedRegistries() {
    Map<String, MetricRegistry> registries = new MemqMain().createMetricsRegistryMap();

    assertNotNull("cluster registry must exist before reporters start",
        registries.get(MemqGovernor.CLUSTER_METRICS_REGISTRY));
    assertNotNull(registries.get("_misc"));
    assertNotNull(registries.get("_jvm"));
  }
}
