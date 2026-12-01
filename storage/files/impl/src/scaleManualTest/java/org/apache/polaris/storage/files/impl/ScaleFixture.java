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

import com.google.common.collect.AbstractIterator;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.IcebergBridge;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.avro.Avro;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.inmemory.InMemoryInputFile;
import org.apache.iceberg.inmemory.InMemoryOutputFile;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.SeekableInputStream;
import org.apache.iceberg.io.SupportsBulkOperations;
import org.apache.iceberg.io.SupportsPrefixOperations;
import org.apache.iceberg.types.Types;

/**
 * A synthetic table, served by a virtual object store.
 *
 * <p>Every snapshot adds {@code manifestsPerSnapshot} new manifest files with {@code
 * dataFilesPerManifest} data files each. With {@link History#APPEND}, a snapshot also references
 * the manifest files of all previous snapshots, like a table that only receives appends and whose
 * manifests are never merged. With {@link History#BOUNDED}, a snapshot references only its own
 * manifest files, which approximates tables with merged or rewritten manifests, whose manifest
 * lists stay bounded.
 *
 * <p>The table metadata is generated once, manifest lists and manifest files are generated on each
 * read. Data files are not stored, their locations are generated for listings. All operations are
 * counted.
 */
final class ScaleFixture implements SupportsPrefixOperations, SupportsBulkOperations {
  enum History {
    APPEND,
    BOUNDED
  }

  static final String LOCATION = "s3://bucket/ns/table";
  static final String METADATA_LOCATION = LOCATION + "/metadata/00001-table.metadata.json";
  private static final PartitionSpec SPEC = PartitionSpec.unpartitioned();

  final int numSnapshots;
  final int manifestsPerSnapshot;
  final int dataFilesPerManifest;
  final History history;

  private final Map<String, Supplier<byte[]>> objects = new HashMap<>();
  private final ManifestFile[] manifests;

  final AtomicLong metadataReads = new AtomicLong();
  final AtomicLong manifestListReads = new AtomicLong();
  final AtomicLong manifestReads = new AtomicLong();
  final AtomicLong existsChecks = new AtomicLong();
  final AtomicLong listedFiles = new AtomicLong();
  final AtomicLong singleDeletes = new AtomicLong();
  final AtomicLong bulkDeletes = new AtomicLong();
  final AtomicLong bulkDeletedFiles = new AtomicLong();

  ScaleFixture(
      int numSnapshots, int manifestsPerSnapshot, int dataFilesPerManifest, History history) {
    this.numSnapshots = numSnapshots;
    this.manifestsPerSnapshot = manifestsPerSnapshot;
    this.dataFilesPerManifest = dataFilesPerManifest;
    this.history = history;

    var schema = new Schema(1, Types.NestedField.required(1, "id", Types.LongType.get()));

    manifests = new ManifestFile[numSnapshots * manifestsPerSnapshot];
    for (var snapshot = 1; snapshot <= numSnapshots; snapshot++) {
      for (var m = 0; m < manifestsPerSnapshot; m++) {
        var outputFile = new InMemoryOutputFile(manifestPath(snapshot, m));
        manifests[manifestIndex(snapshot, m)] = writeManifest(snapshot, m, outputFile);
        var manifestSnapshot = snapshot;
        var manifest = m;
        objects.put(
            manifestPath(snapshot, m),
            () -> {
              var regenerated = new InMemoryOutputFile(manifestPath(manifestSnapshot, manifest));
              writeManifest(manifestSnapshot, manifest, regenerated);
              return regenerated.toByteArray();
            });
      }
      var lastSnapshot = snapshot;
      objects.put(manifestListPath(snapshot), () -> manifestList(lastSnapshot));
    }

    var metadataBuilder =
        TableMetadata.buildFrom(
            TableMetadata.newTableMetadata(schema, SPEC, LOCATION, Map.of()).withUUID());
    for (var snapshot = 1; snapshot <= numSnapshots; snapshot++) {
      metadataBuilder.addSnapshot(
          IcebergBridge.mockSnapshot(
              snapshot,
              snapshot,
              snapshot > 1 ? (long) snapshot - 1 : null,
              1_000_000L + snapshot,
              "append",
              Map.of(),
              schema.schemaId(),
              manifestListPath(snapshot),
              (long) manifestsPerSnapshot * dataFilesPerManifest));
    }
    var metadataBytes = TableMetadataParser.toJson(metadataBuilder.build()).getBytes(UTF_8);
    objects.put(METADATA_LOCATION, () -> metadataBytes);
  }

  private ManifestFile writeManifest(int snapshot, int manifest, OutputFile outputFile) {
    var writer = ManifestFiles.write(2, SPEC, outputFile, (long) snapshot);
    try (writer) {
      for (var f = 0; f < dataFilesPerManifest; f++) {
        writer.add(
            DataFiles.builder(SPEC)
                .withFormat(FileFormat.PARQUET)
                .withPath(dataFilePath(snapshot, manifest, f))
                .withFileSizeInBytes(1024)
                .withRecordCount(1)
                .build());
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return writer.toManifestFile();
  }

  /** Number of distinct files referenced by the table, including the table metadata. */
  long referencedFiles() {
    return 1L + numSnapshots + (long) manifests.length * (1 + dataFilesPerManifest);
  }

  private int manifestIndex(int snapshot, int manifest) {
    return (snapshot - 1) * manifestsPerSnapshot + manifest;
  }

  private static String manifestListPath(int snapshot) {
    return format("%s/metadata/snap-%05d.avro", LOCATION, snapshot);
  }

  private static String manifestPath(int snapshot, int manifest) {
    return format("%s/metadata/%05d-%03d-m0.avro", LOCATION, snapshot, manifest);
  }

  private static String dataFilePath(int snapshot, int manifest, int file) {
    return format("%s/data/%05d/%03d/%06d.parquet", LOCATION, snapshot, manifest, file);
  }

  /**
   * The manifest list of a snapshot references the manifests of all snapshots up to it, or only its
   * own manifests, see {@link History}.
   */
  private byte[] manifestList(int snapshot) {
    OutputFile outputFile = new InMemoryOutputFile(manifestListPath(snapshot));
    try (var writer =
        Avro.write(outputFile)
            .schema(ManifestFile.schema())
            .named("manifest_file")
            .overwrite()
            .<ManifestFile>build()) {
      var first = history == History.APPEND ? 0 : (snapshot - 1) * manifestsPerSnapshot;
      for (var i = first; i < snapshot * manifestsPerSnapshot; i++) {
        writer.add(manifests[i]);
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return ((InMemoryOutputFile) outputFile).toByteArray();
  }

  @Override
  public InputFile newInputFile(String path) {
    return new InputFile() {
      private InputFile delegate() {
        var object = objects.get(path);
        if (object == null) {
          throw new NotFoundException("No such file: %s", path);
        }
        return new InMemoryInputFile(path, object.get());
      }

      @Override
      public long getLength() {
        return delegate().getLength();
      }

      @Override
      public SeekableInputStream newStream() {
        var stream = delegate().newStream();
        if (path.endsWith(".metadata.json")) {
          metadataReads.incrementAndGet();
        } else if (path.contains("/snap-")) {
          manifestListReads.incrementAndGet();
        } else {
          manifestReads.incrementAndGet();
        }
        return stream;
      }

      @Override
      public String location() {
        return path;
      }

      @Override
      public boolean exists() {
        existsChecks.incrementAndGet();
        return true;
      }
    };
  }

  @Override
  public OutputFile newOutputFile(String path) {
    throw new UnsupportedOperationException();
  }

  @Override
  public void deleteFile(String path) {
    singleDeletes.incrementAndGet();
  }

  @Override
  public void deleteFiles(Iterable<String> pathsToDelete) {
    bulkDeletes.incrementAndGet();
    for (var ignored : pathsToDelete) {
      bulkDeletedFiles.incrementAndGet();
    }
  }

  /** Lists all files of the table, if the given prefix is the table location or a parent. */
  @Override
  public Iterable<FileInfo> listPrefix(String prefix) {
    if (!(LOCATION + "/").startsWith(prefix)) {
      return List.of();
    }
    return () ->
        new AbstractIterator<>() {
          // metadata, then all manifest lists, then per manifest: the manifest + its data files
          private long index = -1;
          private final long total = referencedFiles();

          @Override
          protected FileInfo computeNext() {
            if (++index >= total) {
              return endOfData();
            }
            listedFiles.incrementAndGet();
            return new FileInfo(location(index), 1024L, 1L);
          }

          private String location(long i) {
            if (i == 0) {
              return METADATA_LOCATION;
            }
            i--;
            if (i < numSnapshots) {
              return manifestListPath((int) i + 1);
            }
            i -= numSnapshots;
            var perManifest = 1 + dataFilesPerManifest;
            var manifest = (int) (i / perManifest);
            var inManifest = (int) (i % perManifest);
            var snapshot = manifest / manifestsPerSnapshot + 1;
            var m = manifest % manifestsPerSnapshot;
            return inManifest == 0
                ? manifestPath(snapshot, m)
                : dataFilePath(snapshot, m, inManifest - 1);
          }
        };
  }

  @Override
  public void deletePrefix(String prefix) {
    throw new UnsupportedOperationException();
  }

  @Override
  public Map<String, String> properties() {
    return Map.of();
  }
}
