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

import static java.lang.String.format;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

/**
 * Compares peak heap and runtime of the {@link PurgeApproach purge approaches} on synthetic tables
 * with a large history, see {@link ScaleFixture}.
 *
 * <p>Each measurement runs in a dedicated JVM, see {@link ScaleRun}. The primary heap metric is the
 * smallest maximum heap size ({@code -Xmx}) with which a purge completes, determined by bisection.
 * That number includes the fixture itself, which is reported as "baseline". The peak heap after
 * major garbage collections is taken from the run with that smallest heap size. The runtime is
 * measured with the maximum heap size and includes generating the synthetic manifest lists, it is
 * not representative for real object stores.
 *
 * <p>Close to the smallest heap size, a purge can spend nearly all its time in full garbage
 * collections without failing with an {@link OutOfMemoryError}, because the serial collector has no
 * GC overhead limit. Such GC thrashing is as bad as an {@code OutOfMemoryError} in practice, so a
 * bisection run that takes longer than {@code scale.timeoutFactor} times the runtime with the
 * maximum heap size, at least one minute, counts as not completed.
 *
 * <p>Not run via {@code check}. Run with {@code ./gradlew
 * :polaris-storage-files-impl:scaleManualTest} and configure via Gradle properties:
 *
 * <ul>
 *   <li>{@code scale.fixtures}: comma separated list of {@code
 *       <snapshots>x<new-manifests-per-snapshot>x<data-files-per-manifest>[:<history>]}, see {@link
 *       ScaleFixture.History}, defaults to {@code APPEND}
 *   <li>{@code scale.approaches}: comma separated list of {@link PurgeApproach} names
 *   <li>{@code scale.maxHeapMb}: maximum heap size, also the upper bound of the bisection
 *   <li>{@code scale.minHeap}: whether to determine the smallest maximum heap size
 *   <li>{@code scale.heapResolutionMb}: resolution of the bisection
 *   <li>{@code scale.timeoutFactor}: timeout of a bisection run relative to the runtime with the
 *       maximum heap size
 * </ul>
 *
 * <p>The results are printed and written to {@code build/scale-results.md}.
 */
public class ScaleHarnessManualTest {

  @Test
  public void compareApproaches() throws Exception {
    var fixtures = property("scale.fixtures", "100x1x1000,1000x1x100,200x5x1000").split(",");
    var approaches =
        Arrays.stream(property("scale.approaches", String.join(",", approachNames())).split(","))
            .map(PurgeApproach::valueOf)
            .toList();
    var maxHeapMb = Integer.parseInt(property("scale.maxHeapMb", "4096"));
    var minHeap = Boolean.parseBoolean(property("scale.minHeap", "true"));
    var heapResolutionMb = Integer.parseInt(property("scale.heapResolutionMb", "8"));
    var timeoutFactor = Integer.parseInt(property("scale.timeoutFactor", "3"));

    var lines = new ArrayList<String>();
    lines.add(
        "| Fixture | Approach | Min -Xmx (MB) | Baseline (MB) | Peak after major GC at min -Xmx (MB) |"
            + " Runtime"
            + " (ms) | Metadata reads | Manifest-list reads | Manifest reads | Exists checks |"
            + " Listed files | Single deletes | Bulk deletes | Bulk-deleted files | Referenced"
            + " files |");
    lines.add("|---|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|");

    for (var fixture : fixtures) {
      var fixtureAndHistory = fixture.split(":");
      var params =
          Stream.concat(
                  Arrays.stream(fixtureAndHistory[0].split("x")),
                  Stream.of(fixtureAndHistory.length > 1 ? fixtureAndHistory[1] : "APPEND"))
              .toArray(String[]::new);
      assertThat(params).hasSize(4);
      for (var approach : approaches) {
        var result =
            run(approach, params, maxHeapMb, Duration.ofDays(1))
                .orElseThrow(() ->
                    new AssertionError(
                        format(
                            "%s on %s did not complete with -Xmx%dm",
                            approach, fixture, maxHeapMb)));
        assertThat(
                Long.parseLong(result.get("singleDeletes"))
                    + Long.parseLong(result.get("bulkDeletedFiles")))
            .describedAs("deleted files of %s on %s", approach, fixture)
            .isGreaterThanOrEqualTo(Long.parseLong(result.get("referencedFiles")));

        var timeout =
            Duration.ofMillis(
                Math.max(60_000L, timeoutFactor * Long.parseLong(result.get("runtimeMs"))));
        var minHeapResult =
            minHeap
                ? minHeapResult(approach, params, maxHeapMb, heapResolutionMb, timeout)
                : Optional.<Map<String, String>>empty();

        lines.add(
            format(
                "| %s | %s | %s | %d | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |",
                fixture,
                approach,
                minHeapResult.map(r -> r.get("heapMb")).orElse("-"),
                Long.parseLong(result.get("baselineBytes")) >> 20,
                minHeapResult
                    .map(r -> Long.toString(Long.parseLong(r.get("peakAfterMajorGcBytes")) >> 20))
                    .orElse("-"),
                result.get("runtimeMs"),
                result.get("metadataReads"),
                result.get("manifestListReads"),
                result.get("manifestReads"),
                result.get("existsChecks"),
                result.get("listedFiles"),
                result.get("singleDeletes"),
                result.get("bulkDeletes"),
                result.get("bulkDeletedFiles"),
                result.get("referencedFiles")));
        System.out.println(lines.getLast());
      }
    }

    var report = String.join("\n", lines) + "\n";
    System.out.println(report);
    var outputFile = System.getProperty("scale.outputFile");
    if (outputFile != null) {
      Files.writeString(Path.of(outputFile), report, UTF_8);
    }
  }

  /**
   * Bisects the smallest maximum heap size with which the purge completes, returns the result of
   * that run, which includes the maximum heap size in MB as {@code heapMb}.
   */
  private static Optional<Map<String, String>> minHeapResult(
      PurgeApproach approach, String[] params, int maxHeapMb, int resolutionMb, Duration timeout)
      throws IOException, InterruptedException {
    var fails = 0;
    var completes = maxHeapMb;
    Optional<Map<String, String>> completed = Optional.empty();
    while (completes - fails > resolutionMb) {
      var heapMb = (fails + completes) / 2;
      var result = run(approach, params, heapMb, timeout);
      if (result.isPresent()) {
        completes = heapMb;
        completed = result;
      } else {
        fails = heapMb;
      }
    }
    return completed;
  }

  /**
   * Runs the purge in a dedicated JVM, returns the result, if the purge completed within the
   * timeout.
   */
  private static Optional<Map<String, String>> run(
      PurgeApproach approach, String[] params, int heapMb, Duration timeout)
      throws IOException, InterruptedException {
    var command = new ArrayList<String>();
    command.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
    command.add("-Xmx" + heapMb + "m");
    command.add("-XX:+UseSerialGC");
    command.add("-XX:+ExitOnOutOfMemoryError");
    command.add("-cp");
    command.add(System.getProperty("java.class.path"));
    command.add(ScaleRun.class.getName());
    command.add(approach.name());
    command.addAll(List.of(params));

    var outputFile = Files.createTempFile("scale-run", ".log");
    String output;
    int exitValue;
    try {
      var process =
          new ProcessBuilder(command)
              .redirectErrorStream(true)
              .redirectOutput(outputFile.toFile())
              .start();
      if (!process.waitFor(timeout.toMillis(), TimeUnit.MILLISECONDS)) {
        process.destroyForcibly().waitFor();
        return Optional.empty();
      }
      exitValue = process.exitValue();
      output = Files.readString(outputFile, UTF_8);
    } finally {
      Files.deleteIfExists(outputFile);
    }
    if (exitValue != 0) {
      if (!output.contains("OutOfMemoryError")) {
        throw new AssertionError("Unexpected failure of " + command + ":\n" + output);
      }
      return Optional.empty();
    }
    return output
        .lines()
        .filter(line -> line.startsWith(ScaleRun.RESULT_PREFIX))
        .findFirst()
        .map(line -> {
          var result = new LinkedHashMap<String, String>();
          result.put("heapMb", Integer.toString(heapMb));
          for (var entry : line.substring(ScaleRun.RESULT_PREFIX.length()).split(" ")) {
            var keyValue = entry.split("=", 2);
            result.put(keyValue[0], keyValue[1]);
          }
          return result;
        });
  }

  private static List<String> approachNames() {
    return Arrays.stream(PurgeApproach.values()).map(Enum::name).toList();
  }

  private static String property(String name, String defaultValue) {
    var value = System.getProperty(name);
    return value != null && !value.isBlank() ? value : defaultValue;
  }
}
