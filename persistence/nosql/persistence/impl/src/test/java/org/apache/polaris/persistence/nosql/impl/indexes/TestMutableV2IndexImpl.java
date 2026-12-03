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
package org.apache.polaris.persistence.nosql.impl.indexes;

import static org.apache.polaris.persistence.nosql.api.index.IndexKey.INDEX_KEY_SERIALIZER;
import static org.apache.polaris.persistence.nosql.api.index.IndexKey.key;
import static org.apache.polaris.persistence.nosql.impl.indexes.IndexesInternal.deserializeStoreIndex;
import static org.apache.polaris.persistence.nosql.impl.indexes.IndexesInternal.indexElement;
import static org.apache.polaris.persistence.nosql.impl.indexes.TestReadOnlyV2IndexImpl.writeV2;
import static org.assertj.core.api.Assertions.assertThat;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.TreeMap;
import org.apache.polaris.persistence.nosql.api.index.IndexKey;
import org.apache.polaris.persistence.nosql.impl.indexes.IndexesInternal.IndexAccess;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TestMutableV2IndexImpl {
  private static final V2IndexFormat.Options SMALL_BLOCKS = new V2IndexFormat.Options(8, 3);

  private static IndexKey entryKey(int i) {
    return key("namespace/" + i % 7 + "/leaf/" + i);
  }

  private static IndexKey value(int i) {
    return key("value/" + "x".repeat(i % 13) + i);
  }

  private static MutableV2IndexImpl<IndexKey> mutable(ByteBuffer bytes) {
    return new MutableV2IndexImpl<>(
        new ReadOnlyV2IndexImpl<>(bytes, INDEX_KEY_SERIALIZER), SMALL_BLOCKS);
  }

  /**
   * Applies random changes to a V2 index and to a model, serializing, splitting and reloading the
   * index in between. Also verifies that earlier serialized indexes are not affected.
   */
  @ParameterizedTest
  @ValueSource(longs = {1L, 42L, 81215L, 0x5eedL})
  void randomChangesMatchModel(long seed) {
    var random = new Random(seed);
    var keys = new ArrayList<IndexKey>();
    for (var i = 0; i < 120; i++) {
      keys.add(entryKey(i));
    }
    var model = new TreeMap<IndexKey, IndexKey>();
    List<IndexSpi<IndexKey>> parts =
        List.of(mutable(V2IndexWriter.empty(INDEX_KEY_SERIALIZER).serialize()));
    var snapshots = new ArrayList<Snapshot>();

    for (var step = 0; step < 400; step++) {
      var key = keys.get(random.nextInt(keys.size()));
      var part = parts.getFirst();
      for (var candidate : parts) {
        if (candidate.first() != null && candidate.first().compareTo(key) <= 0) {
          part = candidate;
        }
      }
      switch (random.nextInt(6)) {
        case 0, 1 -> {
          var value = random.nextInt(5) == 0 ? null : value(step);
          var expected =
              !model.containsKey(key)
                  ? IndexSpi.AddResult.NEW_KEY
                  : model.get(key) == null
                      ? IndexSpi.AddResult.UPDATED_NO_VALUE
                      : IndexSpi.AddResult.UPDATED;
          assertThat(part.add(indexElement(key, value))).isEqualTo(expected);
          model.put(key, value);
        }
        case 2 -> {
          assertThat(part.remove(key)).isEqualTo(model.containsKey(key));
          model.remove(key);
        }
        case 3 -> {
          var serialized = new ArrayList<ByteBuffer>();
          var reloaded = new ArrayList<IndexSpi<IndexKey>>();
          for (var previous : parts) {
            var split = random.nextBoolean() ? previous.splitByTargetSize(300) : List.of(previous);
            for (var p : split) {
              var size = p.estimatedSerializedSize();
              var bytes = p.serialize();
              assertThat(bytes.remaining()).isEqualTo(size);
              if (split.size() > 1 && p.asKeyList().size() > 1) {
                assertThat(size).isLessThanOrEqualTo(300);
              }
              serialized.add(bytes);
              reloaded.add(mutable(bytes));
            }
          }
          if (reloaded.isEmpty()) {
            reloaded.add(mutable(V2IndexWriter.empty(INDEX_KEY_SERIALIZER).serialize()));
          }
          parts = reloaded;
          snapshots.add(new Snapshot(serialized, new TreeMap<>(model)));
        }
        default -> {
          var lower = keys.get(random.nextInt(keys.size()));
          var range = new ArrayList<IndexKey>();
          for (var p : parts) {
            p.elementIterator(lower, null, false).forEachRemaining(e -> range.add(e.key()));
          }
          assertThat(range).containsExactlyElementsOf(model.tailMap(lower, true).keySet());
        }
      }
      verify(parts, model);
    }

    for (var snapshot : snapshots) {
      verify(
          snapshot.parts.stream()
              .map(b ->
                  deserializeStoreIndex(b.duplicate(), INDEX_KEY_SERIALIZER, IndexAccess.READ_ONLY))
              .toList(),
          snapshot.model);
    }
  }

  private record Snapshot(List<ByteBuffer> parts, TreeMap<IndexKey, IndexKey> model) {}

  private static void verify(List<IndexSpi<IndexKey>> parts, TreeMap<IndexKey, IndexKey> model) {
    if (parts.isEmpty()) {
      assertThat(model).isEmpty();
      return;
    }
    var forward = new ArrayList<IndexKey>();
    for (var part : parts) {
      var local = new ArrayList<IndexKey>();
      part.elementIterator()
          .forEachRemaining(e -> {
            local.add(e.key());
            assertThat(e.valueNullable()).isEqualTo(model.get(e.key()));
          });
      assertThat(part.asKeyList()).containsExactlyElementsOf(local);
      assertThat(part.first()).isEqualTo(local.isEmpty() ? null : local.getFirst());
      assertThat(part.last()).isEqualTo(local.isEmpty() ? null : local.getLast());
      forward.addAll(local);
    }
    assertThat(forward).containsExactlyElementsOf(model.keySet());

    var reverse = new ArrayList<IndexKey>();
    for (var part : parts.reversed()) {
      part.reverseElementIterator().forEachRemaining(e -> reverse.add(e.key()));
    }
    assertThat(reverse).containsExactlyElementsOf(model.descendingKeySet());

    var prefix = key("namespace/3/");
    var prefixed = new ArrayList<IndexKey>();
    for (var part : parts) {
      part.elementIterator(prefix, prefix, false).forEachRemaining(e -> prefixed.add(e.key()));
    }
    assertThat(prefixed)
        .containsExactlyElementsOf(
            model.keySet().stream().filter(k -> k.startsWith(prefix)).toList());

    for (var key : List.of(entryKey(3), entryKey(50), entryKey(119))) {
      var part = parts.getFirst();
      for (var candidate : parts) {
        if (candidate.first() != null && candidate.first().compareTo(key) <= 0) {
          part = candidate;
        }
      }
      assertThat(part.containsElement(key)).isEqualTo(model.containsKey(key));
      assertThat(part.contains(key)).isEqualTo(model.get(key) != null);
      assertThat(part.get(key)).isEqualTo(model.get(key));
    }
  }

  @Test
  void unchangedIndexKeepsBaseBytes() {
    var bytes = writeV2(source(100), SMALL_BLOCKS);
    var index = mutable(bytes);
    assertThat(index.isModified()).isFalse();
    assertThat(index.serialize()).isEqualTo(bytes);
    assertThat(index.estimatedSerializedSize()).isEqualTo(bytes.remaining());

    // Adding and removing a new key leaves the content unchanged.
    index.put(key("new"), key("value"));
    index.remove(key("new"));
    assertThat(index.isModified()).isTrue();
    assertThat(index.serialize()).isEqualTo(bytes);
  }

  @Test
  void convertsVersion1OnlyWhenModified() {
    var source = source(100);
    var version1 = source.serialize();
    var index = MutableV2IndexImpl.fromVersion1(version1, INDEX_KEY_SERIALIZER);
    assertThat(index.asKeyList()).containsExactlyElementsOf(source.asKeyList());
    assertThat(index.serialize()).isEqualTo(version1);
    assertThat(index.estimatedSerializedSize()).isEqualTo(version1.remaining());

    index.put(key("new"), key("value"));
    var output = index.serialize();
    assertThat(output.get(0)).isEqualTo((byte) V2IndexFormat.VERSION);
    var read = deserializeStoreIndex(output, INDEX_KEY_SERIALIZER, IndexAccess.READ_ONLY);
    assertThat(read.asKeyList()).hasSize(101).containsAll(source.asKeyList());
    assertThat(read.get(key("new"))).isEqualTo(key("value"));
  }

  @Test
  void copiesUnchangedBlocks() {
    var source = source(100);
    var bytes = writeV2(source, SMALL_BLOCKS);
    var base = new ReadOnlyV2IndexImpl<>(bytes, INDEX_KEY_SERIALIZER);
    var last = source.asKeyList().getLast();

    // Replace a value with one of the same length.
    var index = mutable(bytes);
    index.put(last, key(source.get(last).toString().replace('/', '-')));
    var output = index.serialize();
    var updated = new ReadOnlyV2IndexImpl<>(output, INDEX_KEY_SERIALIZER);
    assertThat(updated.blockCount()).isEqualTo(base.blockCount());
    var lastBlock = base.blockCount() - 1;
    var unchanged = base.block(lastBlock).start();
    assertThat(output.duplicate().limit(unchanged)).isEqualTo(bytes.duplicate().limit(unchanged));
    // Key records of the changed block are copied.
    var block = base.block(lastBlock);
    var keyRecords = block.keyRecords() + block.keyBytes();
    assertThat(output.duplicate().limit(keyRecords).position(block.start()))
        .isEqualTo(bytes.duplicate().limit(keyRecords).position(block.start()));
    assertThat(updated.get(last)).isEqualTo(index.get(last));
  }

  @Test
  void splitsGrowingBlocks() {
    var source = source(8);
    var index = mutable(writeV2(source, SMALL_BLOCKS));
    for (var i = 0; i < 30; i++) {
      index.put(key("namespace/3/leaf/3-" + i), value(i));
    }
    var updated = new ReadOnlyV2IndexImpl<>(index.serialize(), INDEX_KEY_SERIALIZER);
    assertThat(updated.blockCount()).isEqualTo(5);
    assertThat(updated.asKeyList()).containsExactlyElementsOf(index.asKeyList());
  }

  @Test
  void removesEmptyBlocks() {
    var source = source(20);
    var index = mutable(writeV2(source, SMALL_BLOCKS));
    for (var key : source.asKeyList()) {
      index.remove(key);
    }
    var bytes = index.serialize();
    assertThat(bytes).isEqualTo(V2IndexWriter.empty(INDEX_KEY_SERIALIZER).serialize());
  }

  @Test
  void splitsSingleBlockIntoEntries() {
    var source = source(8);
    var index = mutable(writeV2(source, V2IndexFormat.DEFAULT));
    var parts = index.splitByTargetSize(1);
    assertThat(parts).hasSize(8);
    var keys = new ArrayList<IndexKey>();
    for (var part : parts) {
      assertThat(part.isModified()).isTrue();
      keys.addAll(part.asKeyList());
    }
    assertThat(keys).containsExactlyElementsOf(source.asKeyList());
  }

  private static IndexSpi<IndexKey> source(int entries) {
    var index = new IndexImpl<>(INDEX_KEY_SERIALIZER);
    for (var i = 0; i < entries; i++) {
      index.put(entryKey(i), value(i));
    }
    return index;
  }
}
