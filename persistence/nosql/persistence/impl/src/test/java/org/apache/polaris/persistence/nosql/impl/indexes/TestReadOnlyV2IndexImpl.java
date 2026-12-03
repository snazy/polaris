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
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.List;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.apache.polaris.persistence.nosql.api.index.IndexKey;
import org.apache.polaris.persistence.nosql.impl.indexes.IndexesInternal.IndexAccess;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

class TestReadOnlyV2IndexImpl {
  // Indexes with the entries a=x and ab=y, the blocks are on the second line.

  /** Values with the same length, as written by {@link V2IndexWriter}. */
  private static final String STRIDE =
      "02020000000f" + "300301620178017901" + "0000000100010000000600000000000000216101";

  /** Value-end table instead of equal value lengths. */
  private static final String ENDS =
      "020200000011" + "6003016201020478017901" + "0000000100010000000600000000000000236101";

  // Encodings that are not supported, see V2-FORMAT.md

  /** Block flag 0x01, keys sharing a block prefix. */
  private static final String SHARED_PREFIX_KEYS =
      "020200000012" + "610001026201020478017901" + "0000000100010000000600000000000000246101";

  /** Block flag 0x80, front-coded keys after a block prefix. */
  private static final String FRONT_CODED_PREFIX_KEYS =
      "020200000013" + "e0000103006201020478017901" + "0000000100010000000600000000000000256101";

  /** Prefix-compressed directory keys. */
  private static final String PREFIX_DIRECTORY_KEYS =
      "020200000011" + "6003016201020478017901" + "00000001010200000006000000000000002300026101";

  private static ByteBuffer hex(String hex) {
    return ByteBuffer.wrap(HexFormat.of().parseHex(hex));
  }

  private static IndexSpi<IndexKey> twoEntries() {
    var index = new IndexImpl<>(INDEX_KEY_SERIALIZER);
    index.put(key("a"), key("x"));
    index.put(key("ab"), key("y"));
    return index;
  }

  @Test
  void writesGolden() {
    assertThat(V2IndexWriter.write(twoEntries(), INDEX_KEY_SERIALIZER)).isEqualTo(hex(STRIDE));
  }

  @ParameterizedTest
  @ValueSource(strings = {STRIDE, ENDS})
  void readsGolden(String golden) {
    var bytes = hex(golden);
    var read = deserializeStoreIndex(bytes, INDEX_KEY_SERIALIZER, IndexAccess.READ_ONLY);
    assertThat(read).isExactlyInstanceOf(ReadOnlyV2IndexImpl.class);
    assertThat(read.asKeyList()).containsExactly(key("a"), key("ab"));
    assertThat(read.get(key("a"))).isEqualTo(key("x"));
    assertThat(read.get(key("ab"))).isEqualTo(key("y"));
    assertThat(read.get(key("0"))).isNull();
    assertThat(read.get(key("aa"))).isNull();
    assertThat(read.get(key("z"))).isNull();
    assertThat(read.serialize()).isEqualTo(bytes);
    assertThat(read.estimatedSerializedSize()).isEqualTo(bytes.remaining());
    assertThatThrownBy(() -> read.put(key("b"), key("z")))
        .isInstanceOf(UnsupportedOperationException.class);

    var mutable = deserializeStoreIndex(bytes, INDEX_KEY_SERIALIZER, IndexAccess.MUTABLE);
    assertThat(mutable).isExactlyInstanceOf(MutableV2IndexImpl.class);
    assertThat(mutable.serialize()).isEqualTo(bytes);
    mutable.put(key("ab"), key("updated"));
    mutable.remove(key("a"));
    mutable.put(key("ac"), key("added"));
    var reloaded =
        deserializeStoreIndex(mutable.serialize(), INDEX_KEY_SERIALIZER, IndexAccess.READ_ONLY);
    assertThat(reloaded.asKeyList()).containsExactly(key("ab"), key("ac"));
    assertThat(reloaded.get(key("ab"))).isEqualTo(key("updated"));
    assertThat(reloaded.get(key("ac"))).isEqualTo(key("added"));
    assertThat(read.get(key("a"))).isEqualTo(key("x"));
  }

  @Test
  void readsPositionedInput() {
    var golden = HexFormat.of().parseHex(STRIDE);
    var buffer = ByteBuffer.allocate(golden.length + 8);
    buffer.position(4).put(golden).flip().position(4);
    var read = deserializeStoreIndex(buffer, INDEX_KEY_SERIALIZER, IndexAccess.READ_ONLY);
    assertThat(buffer.position()).isEqualTo(4);
    assertThat(read.asKeyList()).containsExactly(key("a"), key("ab"));
    assertThat(read.serialize()).isEqualTo(ByteBuffer.wrap(golden));
  }

  @Test
  void empty() {
    var empty = V2IndexWriter.empty(INDEX_KEY_SERIALIZER);
    assertThat(empty.serialize()).isEqualTo(hex("020000000006" + "000000000001"));
    assertThat(empty.hasElements()).isFalse();
    assertThat(empty.first()).isNull();
    assertThat(empty.get(key("a"))).isNull();
    assertThat(empty.elementIterator()).isExhausted();
    assertThat(empty.reverseElementIterator()).isExhausted();
  }

  @ParameterizedTest
  @ValueSource(strings = {SHARED_PREFIX_KEYS, FRONT_CODED_PREFIX_KEYS, PREFIX_DIRECTORY_KEYS})
  void rejectsUnsupportedEncodings(String hex) {
    assertThatThrownBy(() ->
            deserializeStoreIndex(hex(hex), INDEX_KEY_SERIALIZER, IndexAccess.READ_ONLY)
                .get(key("ab")))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @ParameterizedTest
  @ValueSource(ints = {0x01, 0x08, 0x18, 0x22, 0x44, 0x80})
  void rejectsUnsupportedBlockFlags(int flags) {
    var bytes = hex(STRIDE).put(6, (byte) flags);
    assertThatThrownBy(() ->
            deserializeStoreIndex(bytes, INDEX_KEY_SERIALIZER, IndexAccess.READ_ONLY)
                .get(key("ab")))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @ParameterizedTest
  @ValueSource(strings = {STRIDE, ENDS})
  void rejectsTruncatedIndexes(String golden) {
    var bytes = HexFormat.of().parseHex(golden);
    for (var length = 0; length < bytes.length; length++) {
      var truncated = ByteBuffer.wrap(bytes, 0, length);
      assertThatThrownBy(
              () -> {
                var read =
                    deserializeStoreIndex(truncated, INDEX_KEY_SERIALIZER, IndexAccess.READ_ONLY);
                read.elementIterator().forEachRemaining(InternalIndexElement::valueNullable);
              })
          .isInstanceOfAny(
              IllegalArgumentException.class,
              BufferUnderflowException.class,
              IndexOutOfBoundsException.class);
    }
  }

  @Test
  void rejectsEmptyKeySuffix() {
    // The second key record retains 2 bytes and has no suffix, repeating the first key.
    var bytes = hex(STRIDE).put(8, (byte) 2);
    var read = deserializeStoreIndex(bytes, INDEX_KEY_SERIALIZER, IndexAccess.READ_ONLY);
    assertThatThrownBy(() -> read.asKeyList().get(1)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> read.get(key("ab"))).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> read.elementIterator().forEachRemaining(e -> {}))
        .isInstanceOf(IllegalArgumentException.class);
  }

  // Equivalence with IndexImpl

  static Stream<Arguments> layouts() {
    return Stream.of(
            new V2IndexFormat.Options(1, 1),
            new V2IndexFormat.Options(4, 2),
            V2IndexFormat.DEFAULT,
            new V2IndexFormat.Options(V2IndexFormat.MAX_BLOCK_ENTRIES, 100))
        .flatMap(options -> Stream.of(0, 1, 2, 63, 64, 65, 300).map(n -> Arguments.of(options, n)));
  }

  private static IndexKey entryKey(int i) {
    return key("namespace/shared-prefix/%03d".formatted(i));
  }

  private static IndexSpi<IndexKey> v1(int entries) {
    var index = new IndexImpl<>(INDEX_KEY_SERIALIZER);
    for (var i = 0; i < entries; i++) {
      index.add(indexElement(entryKey(i), i % 7 == 0 ? null : key("value-" + "x".repeat(i % 5))));
    }
    return index;
  }

  static ByteBuffer writeV2(IndexSpi<IndexKey> index, V2IndexFormat.Options options) {
    var changes = new ArrayList<V2IndexWriter.Change<IndexKey>>();
    index
        .elementIterator()
        .forEachRemaining(e -> changes.add(new V2IndexWriter.Change<>(e.key(), e)));
    return V2IndexWriter.prepare(V2IndexWriter.empty(INDEX_KEY_SERIALIZER), changes, options)
        .serialize();
  }

  @ParameterizedTest
  @MethodSource("layouts")
  void matchesIndexImpl(V2IndexFormat.Options options, int entries) {
    var expected = v1(entries);
    var bytes = writeV2(expected, options);
    var read = new ReadOnlyV2IndexImpl<>(bytes, INDEX_KEY_SERIALIZER);

    assertThat(read.asKeyList()).containsExactlyElementsOf(expected.asKeyList());
    assertThat(read.first()).isEqualTo(expected.first());
    assertThat(read.last()).isEqualTo(expected.last());
    for (var i = -1; i <= entries; i++) {
      for (var key : List.of(entryKey(i), key(entryKey(i) + "x"))) {
        assertThat(read.get(key)).isEqualTo(expected.get(key));
        assertThat(read.contains(key)).isEqualTo(expected.contains(key));
        assertThat(read.containsElement(key)).isEqualTo(expected.containsElement(key));
      }
    }

    var bounds =
        Arrays.asList(
            null,
            key("a"),
            entryKey(0),
            key("namespace/shared-prefix/06"),
            key("namespace/shared-prefix/063x"),
            entryKey(64),
            entryKey(129),
            key("z"));
    for (var lower : bounds) {
      for (var higher : bounds) {
        assertSameResult(
            () -> keys(expected.elementIterator(lower, higher, false)),
            () -> keys(read.elementIterator(lower, higher, false)));
        assertSameResult(
            () -> keys(expected.reverseElementIterator(lower, higher, false)),
            () -> keys(read.reverseElementIterator(lower, higher, false)));
      }
    }
  }

  @Test
  void supportsWideOffsets() {
    var expected = new IndexImpl<>(INDEX_KEY_SERIALIZER);
    // About 60 KiB of key records without shared prefixes and 80 KiB of values in one block
    for (var i = 0; i < 200; i++) {
      expected.put(key("%03d".formatted(i) + "x".repeat(300)), key("v" + "y".repeat(390 + i % 3)));
    }
    var bytes = writeV2(expected, new V2IndexFormat.Options(V2IndexFormat.MAX_BLOCK_ENTRIES, 1));
    var read = new ReadOnlyV2IndexImpl<>(bytes, INDEX_KEY_SERIALIZER);
    var block = read.block(0);
    assertThat(block.keyWidth()).isEqualTo(2);
    assertThat(block.valueWidth()).isEqualTo(4);
    assertThat(keys(read.elementIterator())).containsExactlyElementsOf(expected.asKeyList());
    for (var key : expected.asKeyList()) {
      assertThat(read.get(key)).isEqualTo(expected.get(key));
    }
  }

  private static List<IndexKey> keys(Iterator<InternalIndexElement<IndexKey>> iterator) {
    var keys = new ArrayList<IndexKey>();
    iterator.forEachRemaining(element -> keys.add(element.key()));
    return keys;
  }

  private static void assertSameResult(
      Supplier<List<IndexKey>> expected, Supplier<List<IndexKey>> actual) {
    List<IndexKey> expectedKeys;
    try {
      expectedKeys = expected.get();
    } catch (IllegalArgumentException e) {
      assertThatThrownBy(actual::get).isInstanceOf(IllegalArgumentException.class);
      return;
    }
    assertThat(actual.get()).containsExactlyElementsOf(expectedKeys);
  }
}
