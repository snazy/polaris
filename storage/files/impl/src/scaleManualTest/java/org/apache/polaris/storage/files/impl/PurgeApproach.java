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

import static java.nio.charset.StandardCharsets.UTF_8;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.PartitionStatisticsFile;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StatisticsFile;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.polaris.storage.files.api.FileFilter;
import org.apache.polaris.storage.files.api.PurgeSpec;

/** The purge approaches compared by the scale harness. */
enum PurgeApproach {
  /**
   * Mirrors the file discovery and deletion of the current table cleanup in {@code
   * runtime/service}: {@code TableCleanupTaskHandler}, {@code ManifestFileCleanupTaskHandler} and
   * {@code BatchFileCleanupTaskHandler}, without the task entities and the task scheduling.
   *
   * <p>The table cleanup collects all distinct manifests of all snapshots, checks that each
   * manifest exists and builds one task with the serialized manifest per manifest. All tasks are
   * collected before they are persisted. Each manifest task deletes the files referenced by the
   * manifest individually, then the manifest. Metadata files are deleted in batches of 10, the
   * default of {@code TABLE_METADATA_CLEANUP_BATCH_SIZE}, after checking that each file exists.
   */
  CURRENT_CLEANUP {
    @Override
    void purge(ScaleFixture fileIO) {
      try (var taskStore = new TaskStore()) {
        // The table metadata is only referenced while the tasks are being created.
        taskStore.persist(createAllTasks(fileIO));
        fileIO.deleteFile(ScaleFixture.METADATA_LOCATION);
        executeTasks(fileIO, taskStore);
      }
    }
  },

  /**
   * Mirrors the table cleanup as proposed in apache/polaris#3415 (head {@code 789a4b81}), which
   * deduplicates manifests via a set of manifest paths, generates the tasks lazily and persists
   * them in batches of 100. Task execution is the same as for {@link #CURRENT_CLEANUP}.
   */
  ITERATOR_CLEANUP {
    @Override
    void purge(ScaleFixture fileIO) {
      try (var taskStore = new TaskStore()) {
        var tasks = lazyTasks(fileIO).iterator();
        var batch = new ArrayList<String>(100);
        while (tasks.hasNext()) {
          batch.add(tasks.next());
          if (batch.size() >= 100) {
            taskStore.persist(batch);
            batch.clear();
          }
        }
        taskStore.persist(batch);
        fileIO.deleteFile(ScaleFixture.METADATA_LOCATION);
        executeTasks(fileIO, taskStore);
      }
    }
  },

  /** Purge via the table metadata structure, {@code FileOperations.purgeIcebergTable()}. */
  METADATA_STRUCTURE {
    @Override
    void purge(ScaleFixture fileIO) {
      new FileOperationsImpl(fileIO)
          .purgeIcebergTable(ScaleFixture.METADATA_LOCATION, PurgeSpec.DEFAULT_INSTANCE);
    }
  },

  /** Purge all files below the table's base location. */
  BASE_LOCATION {
    @Override
    void purge(ScaleFixture fileIO) {
      var location =
          TableMetadataParser.read(fileIO, ScaleFixture.METADATA_LOCATION).location() + "/";
      var fileOperations = new FileOperationsImpl(fileIO);
      fileOperations.purge(
          fileOperations.findFiles(location, FileFilter.alwaysTrue()), PurgeSpec.DEFAULT_INSTANCE);
    }
  };

  abstract void purge(ScaleFixture fileIO);

  private static final String MANIFEST_TASK = "M";
  private static final String METADATA_BATCH_TASK = "B";
  private static final int METADATA_BATCH_SIZE = 10;

  private static List<String> createAllTasks(ScaleFixture fileIO) {
    var tableMetadata = TableMetadataParser.read(fileIO, ScaleFixture.METADATA_LOCATION);
    var tasks =
        tableMetadata.snapshots().stream()
            .flatMap(snapshot -> snapshot.allManifests(fileIO).stream())
            .collect(Collectors.toMap(ManifestFile::path, Function.identity(), (mf1, mf2) -> mf1))
            .values()
            .stream()
            .filter(manifestFile -> fileIO.newInputFile(manifestFile.path()).exists())
            .map(PurgeApproach::manifestTask)
            .collect(Collectors.toCollection(ArrayList::new));
    var metadataFiles = metadataFiles(tableMetadata).toList();
    for (var i = 0; i < metadataFiles.size(); i += METADATA_BATCH_SIZE) {
      tasks.add(
          metadataBatchTask(
              metadataFiles.subList(i, Math.min(i + METADATA_BATCH_SIZE, metadataFiles.size()))));
    }
    return tasks;
  }

  private static Stream<String> lazyTasks(ScaleFixture fileIO) {
    var tableMetadata = TableMetadataParser.read(fileIO, ScaleFixture.METADATA_LOCATION);
    var seenPaths = new HashSet<String>();
    var manifestTasks =
        tableMetadata.snapshots().stream()
            .flatMap(snapshot -> snapshot.allManifests(fileIO).stream())
            .filter(manifestFile -> seenPaths.add(manifestFile.path()))
            .filter(manifestFile -> fileIO.newInputFile(manifestFile.path()).exists())
            .map(PurgeApproach::manifestTask);
    var metadataFiles = metadataFiles(tableMetadata).iterator();
    var metadataTasks =
        Stream.generate(
                () -> {
                  var batch = new ArrayList<String>(METADATA_BATCH_SIZE);
                  for (var i = 0; i < METADATA_BATCH_SIZE && metadataFiles.hasNext(); i++) {
                    batch.add(metadataFiles.next());
                  }
                  return batch;
                })
            .takeWhile(batch -> !batch.isEmpty())
            .map(PurgeApproach::metadataBatchTask);
    return Stream.concat(manifestTasks, metadataTasks);
  }

  private static Stream<String> metadataFiles(TableMetadata tableMetadata) {
    return Stream.of(
            tableMetadata.previousFiles().stream().map(TableMetadata.MetadataLogEntry::file),
            tableMetadata.snapshots().stream().map(Snapshot::manifestListLocation),
            tableMetadata.statisticsFiles().stream().map(StatisticsFile::path),
            tableMetadata.partitionStatisticsFiles().stream().map(PartitionStatisticsFile::path))
        .flatMap(Function.identity());
  }

  /** Executes the persisted tasks, like the manifest and batch-file cleanup task handlers. */
  private static void executeTasks(ScaleFixture fileIO, TaskStore taskStore) {
    taskStore.forEach(task -> {
      var separator = task.indexOf(':');
      var payload = task.substring(separator + 1);
      if (task.startsWith(MANIFEST_TASK + ":")) {
        executeManifestTask(fileIO, decodeManifestFile(payload));
      } else {
        var existing =
            Arrays.stream(payload.split("\t"))
                .filter(file -> fileIO.newInputFile(file).exists())
                .toList();
        fileIO.deleteFiles(existing);
      }
    });
  }

  private static void executeManifestTask(ScaleFixture fileIO, ManifestFile manifestFile) {
    if (!fileIO.newInputFile(manifestFile.path()).exists()) {
      return;
    }
    try (var reader = ManifestFiles.read(manifestFile, fileIO, null)) {
      var locations = new ArrayList<String>();
      for (var contentFile : reader) {
        locations.add(contentFile.location());
      }
      locations.forEach(fileIO::deleteFile);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    fileIO.deleteFile(manifestFile.path());
  }

  private static String manifestTask(ManifestFile manifestFile) {
    try {
      return MANIFEST_TASK
          + ":"
          + new String(Base64.getEncoder().encode(ManifestFiles.encode(manifestFile)), UTF_8);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static String metadataBatchTask(List<String> files) {
    return METADATA_BATCH_TASK + ":" + String.join("\t", files);
  }

  private static ManifestFile decodeManifestFile(String encoded) {
    try {
      return ManifestFiles.decode(Base64.getDecoder().decode(encoded.getBytes(UTF_8)));
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /**
   * Stores persisted tasks in a temporary file, not on heap, like tasks persisted in the metastore.
   */
  private static final class TaskStore implements AutoCloseable {
    private final Path file;
    private final BufferedWriter writer;

    TaskStore() {
      try {
        file = Files.createTempFile("purge-tasks", ".txt");
        writer = Files.newBufferedWriter(file, UTF_8);
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }

    void persist(List<String> tasks) {
      try {
        for (var task : tasks) {
          writer.write(task);
          writer.newLine();
        }
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }

    void forEach(Consumer<String> taskConsumer) {
      try {
        writer.flush();
        try (var lines = Files.lines(file, UTF_8)) {
          lines.forEach(taskConsumer);
        }
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }

    @Override
    public void close() {
      try {
        writer.close();
        Files.deleteIfExists(file);
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }
  }
}
