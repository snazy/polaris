/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.polaris.storage.files.impl;

import static java.lang.Integer.parseInt;

import com.sun.management.GarbageCollectionNotificationInfo;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryType;
import java.util.LinkedHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import javax.management.NotificationEmitter;
import javax.management.openmbean.CompositeData;

/**
 * Runs one purge approach against one fixture and prints a single {@code RESULT} line, intended to
 * be run in a dedicated JVM, see {@code ScaleHarnessManualTest}.
 *
 * <p>Arguments: approach, number of snapshots, new manifests per snapshot, data files per manifest,
 * {@link ScaleFixture.History history}.
 */
public final class ScaleRun {
  static final String RESULT_PREFIX = "RESULT ";

  private ScaleRun() {}

  public static void main(String[] args) {
    var approach = PurgeApproach.valueOf(args[0]);
    var fixture =
        new ScaleFixture(
            parseInt(args[1]),
            parseInt(args[2]),
            parseInt(args[3]),
            ScaleFixture.History.valueOf(args[4]));

    var baselineBytes = liveHeapBytes();
    var peakAfterMajorGcBytes = trackPeakHeapAfterMajorGc();

    var started = System.nanoTime();
    approach.purge(fixture);
    var runtimeMillis = (System.nanoTime() - started) / 1_000_000L;

    var result = new LinkedHashMap<String, Object>();
    result.put("runtimeMs", runtimeMillis);
    result.put("baselineBytes", baselineBytes);
    result.put("peakAfterMajorGcBytes", peakAfterMajorGcBytes.get());
    result.put("referencedFiles", fixture.referencedFiles());
    result.put("metadataReads", fixture.metadataReads.get());
    result.put("manifestListReads", fixture.manifestListReads.get());
    result.put("manifestReads", fixture.manifestReads.get());
    result.put("existsChecks", fixture.existsChecks.get());
    result.put("listedFiles", fixture.listedFiles.get());
    result.put("singleDeletes", fixture.singleDeletes.get());
    result.put("bulkDeletes", fixture.bulkDeletes.get());
    result.put("bulkDeletedFiles", fixture.bulkDeletedFiles.get());
    System.out.println(
        RESULT_PREFIX
            + result.entrySet().stream()
                .map(e -> e.getKey() + "=" + e.getValue())
                .collect(Collectors.joining(" ")));
  }

  /** Heap in use after explicit garbage collections. */
  @SuppressWarnings("ExplicitGc")
  private static long liveHeapBytes() {
    System.gc();
    System.gc();
    return ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed();
  }

  /**
   * Tracks the maximum heap usage after major garbage collections, a lower bound of the peak live
   * heap, because major collections only happen when needed.
   */
  private static AtomicLong trackPeakHeapAfterMajorGc() {
    var heapPools =
        ManagementFactory.getMemoryPoolMXBeans().stream()
            .filter(pool -> pool.getType() == MemoryType.HEAP)
            .map(pool -> pool.getName())
            .collect(Collectors.toSet());
    var peak = new AtomicLong();
    for (var gc : ManagementFactory.getGarbageCollectorMXBeans()) {
      ((NotificationEmitter) gc)
          .addNotificationListener(
              (notification, handback) -> {
                if (!GarbageCollectionNotificationInfo.GARBAGE_COLLECTION_NOTIFICATION.equals(
                    notification.getType())) {
                  return;
                }
                var info =
                    GarbageCollectionNotificationInfo.from(
                        (CompositeData) notification.getUserData());
                if (!info.getGcAction().contains("major")) {
                  return;
                }
                var used =
                    info.getGcInfo().getMemoryUsageAfterGc().entrySet().stream()
                        .filter(e -> heapPools.contains(e.getKey()))
                        .mapToLong(e -> e.getValue().getUsed())
                        .sum();
                peak.accumulateAndGet(used, Math::max);
              },
              null,
              null);
    }
    return peak;
  }
}
