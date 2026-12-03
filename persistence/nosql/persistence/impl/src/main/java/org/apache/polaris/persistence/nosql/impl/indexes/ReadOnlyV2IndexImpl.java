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

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;
import static org.apache.polaris.persistence.nosql.impl.indexes.V2IndexFormat.BLOCK_HEADER;
import static org.apache.polaris.persistence.nosql.impl.indexes.V2IndexFormat.DESCRIPTOR;
import static org.apache.polaris.persistence.nosql.impl.indexes.V2IndexFormat.DIRECTORY_HEADER;
import static org.apache.polaris.persistence.nosql.impl.indexes.V2IndexFormat.DIRECTORY_POINTER;
import static org.apache.polaris.persistence.nosql.impl.indexes.V2IndexFormat.KEY_END_WIDTH_1;
import static org.apache.polaris.persistence.nosql.impl.indexes.V2IndexFormat.KEY_END_WIDTH_4;
import static org.apache.polaris.persistence.nosql.impl.indexes.V2IndexFormat.MAX_BLOCK_ENTRIES;
import static org.apache.polaris.persistence.nosql.impl.indexes.V2IndexFormat.STRIDE_VALUES;
import static org.apache.polaris.persistence.nosql.impl.indexes.V2IndexFormat.UNSUPPORTED_BLOCK_FLAGS;
import static org.apache.polaris.persistence.nosql.impl.indexes.V2IndexFormat.VALUE_END_WIDTH_1;
import static org.apache.polaris.persistence.nosql.impl.indexes.V2IndexFormat.VALUE_END_WIDTH_4;
import static org.apache.polaris.persistence.nosql.impl.indexes.V2IndexFormat.offsetAt;
import static org.apache.polaris.persistence.nosql.impl.indexes.V2IndexFormat.varIntAt;
import static org.apache.polaris.persistence.nosql.impl.indexes.V2IndexFormat.widthFromFlags;
import static org.apache.polaris.persistence.varint.VarInt.readVarInt;
import static org.apache.polaris.persistence.varint.VarInt.varIntLen;

import com.google.common.collect.AbstractIterator;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteBuffer;
import java.util.Iterator;
import org.apache.polaris.persistence.nosql.api.index.IndexKey;
import org.apache.polaris.persistence.nosql.api.index.IndexValueSerializer;

/**
 * Read-only view of a version 2 serialized index, see {@code V2-FORMAT.md}.
 *
 * <p>The constructor only validates the header and the block directory. Point lookups use a binary
 * search over the first keys of the blocks in the directory, followed by a binary search within one
 * block. Blocks are validated when they are accessed for the first time.
 */
final class ReadOnlyV2IndexImpl<V> extends AbstractReadOnlyIndex<V> {
  private static final VarHandle BLOCK = MethodHandles.arrayElementVarHandle(Block[].class);

  private final int directoryOffset;
  private final int blockCount;
  private final int descriptors;
  private final Block[] blocks;

  /**
   * Validated layout of a block.
   *
   * @param index index of the block in the directory
   * @param first ordinal of the first entry
   * @param count number of entries
   * @param start position of the block flags
   * @param end position after the last value
   * @param keyEnds position of the key-end table
   * @param keyWidth width of the key-end offsets
   * @param keyRecords position of the first key record
   * @param keyBytes total size of the key records
   * @param valueEnds position of the value-end table, only used without {@code stride}
   * @param valueWidth width of the value-end offsets
   * @param values position of the first value
   * @param stride whether all values have the same size
   * @param valueSize the size of each value, only used with {@code stride}
   */
  record Block(
      int index,
      int first,
      int count,
      int start,
      int end,
      int keyEnds,
      int keyWidth,
      int keyRecords,
      int keyBytes,
      int valueEnds,
      int valueWidth,
      int values,
      boolean stride,
      int valueSize) {}

  ReadOnlyV2IndexImpl(ByteBuffer serialized, IndexValueSerializer<V> serializer) {
    this(serialized.slice(), serializer, entryCount(serialized));
  }

  private ReadOnlyV2IndexImpl(ByteBuffer source, IndexValueSerializer<V> serializer, int count) {
    super(source, serializer, count);
    var limit = source.limit();
    var body = V2IndexFormat.fileHeaderSize(count);
    checkArgument(limit >= body + DIRECTORY_HEADER, "Truncated V2 index");
    directoryOffset = source.getInt(body - DIRECTORY_POINTER);
    checkArgument(
        directoryOffset >= body && directoryOffset <= limit - DIRECTORY_HEADER,
        "Invalid directory offset");
    blockCount = source.getInt(directoryOffset);
    checkArgument(
        blockCount >= 0 && blockCount <= count && (blockCount == 0) == (count == 0),
        "Invalid block count");
    checkArgument(
        source.get(directoryOffset + Integer.BYTES) == V2IndexFormat.FULL_DIRECTORY_KEYS
            && source.get(directoryOffset + Integer.BYTES + 1) == 1,
        "Unsupported directory key encoding");
    descriptors = directoryOffset + DIRECTORY_HEADER;
    var firstKeys = (long) descriptors + (long) blockCount * DESCRIPTOR;
    checkArgument(firstKeys <= limit, "Truncated directory");
    checkArgument(
        blockCount != 0 || (directoryOffset == body && firstKeys == limit), "Invalid empty index");

    var previousStart = 0;
    var previousOrdinal = 0;
    var previousKey = 0;
    for (var i = 0; i < blockCount; i++) {
      var start = blockStart(i);
      var ordinal = firstOrdinal(i);
      var key = firstKeyStart(i);
      if (i == 0) {
        checkArgument(
            start == body && ordinal == 0 && key == firstKeys, "Invalid first block descriptor");
      } else {
        checkArgument(
            start > previousStart && ordinal > previousOrdinal && key > previousKey,
            "Invalid block descriptor");
      }
      checkArgument(
          start < directoryOffset
              && ordinal < count
              && ordinal - previousOrdinal <= MAX_BLOCK_ENTRIES
              && key < limit,
          "Invalid block descriptor");
      previousStart = start;
      previousOrdinal = ordinal;
      previousKey = key;
    }
    checkArgument(count - previousOrdinal <= MAX_BLOCK_ENTRIES, "Invalid block descriptor");
    blocks = new Block[blockCount];
  }

  private static int entryCount(ByteBuffer serialized) {
    var header = serialized.duplicate();
    checkArgument(header.get() == V2IndexFormat.VERSION, "Unexpected index version");
    var count = readVarInt(header);
    checkArgument(count >= 0 && count <= header.remaining(), "Invalid entry count");
    return count;
  }

  // Directory

  private int descriptor(int block, int field) {
    return source.getInt(descriptors + block * DESCRIPTOR + field * Integer.BYTES);
  }

  private int blockStart(int block) {
    return descriptor(block, 0);
  }

  private int firstOrdinal(int block) {
    return descriptor(block, 1);
  }

  private int firstKeyStart(int block) {
    return descriptor(block, 2);
  }

  private int firstKeyEnd(int block) {
    return block + 1 == blockCount ? source.limit() : firstKeyStart(block + 1);
  }

  int blockCount() {
    return blockCount;
  }

  /** Returns the encoded first key of the block. */
  ByteBuffer firstKeyBytes(int block) {
    return source.duplicate().limit(firstKeyEnd(block)).position(firstKeyStart(block)).slice();
  }

  /** Returns the first key of the block, which is memoized as the key of its first entry. */
  private IndexKey firstKey(int block) {
    var ordinal = firstOrdinal(block);
    var key = cachedKey(ordinal);
    if (key == null) {
      var start = firstKeyStart(block);
      var end = firstKeyEnd(block);
      checkArgument(end - start <= IndexImpl.MAX_KEY_BYTES, "Invalid first key");
      var bytes = source.duplicate().limit(end).position(start);
      key = requireNonNull(IndexKey.deserializeKey(bytes));
      checkArgument(!bytes.hasRemaining(), "Invalid first key");
      key = memoizeKey(ordinal, key);
    }
    return key;
  }

  /** Returns the last block whose first key is less than or equal to the given key, or -1. */
  int blockForKey(IndexKey key) {
    var low = 0;
    var high = blockCount - 1;
    while (low <= high) {
      var mid = (low + high) >>> 1;
      if (firstKey(mid).compareTo(key) <= 0) {
        low = mid + 1;
      } else {
        high = mid - 1;
      }
    }
    return high;
  }

  private int blockForOrdinal(int ordinal) {
    var low = 0;
    var high = blockCount - 1;
    while (low <= high) {
      var mid = (low + high) >>> 1;
      if (firstOrdinal(mid) <= ordinal) {
        low = mid + 1;
      } else {
        high = mid - 1;
      }
    }
    return high;
  }

  // Blocks

  Block block(int index) {
    var block = (Block) BLOCK.getVolatile(blocks, index);
    if (block == null) {
      block = parseBlock(index);
      var existing = (Block) BLOCK.compareAndExchange(blocks, index, null, block);
      if (existing != null) {
        block = existing;
      }
    }
    return block;
  }

  private Block parseBlock(int index) {
    var start = blockStart(index);
    var end = index + 1 == blockCount ? directoryOffset : blockStart(index + 1);
    var first = firstOrdinal(index);
    var count = (index + 1 == blockCount ? this.count : firstOrdinal(index + 1)) - first;

    var flags = Byte.toUnsignedInt(source.get(start));
    checkArgument((flags & UNSUPPORTED_BLOCK_FLAGS) == 0, "Unsupported block encoding");
    var stride = (flags & STRIDE_VALUES) != 0;
    var keyWidth = widthFromFlags(flags, KEY_END_WIDTH_4, KEY_END_WIDTH_1);
    var valueWidth = widthFromFlags(flags, VALUE_END_WIDTH_4, VALUE_END_WIDTH_1);

    var keyEnds = start + BLOCK_HEADER;
    var keyRecords = keyEnds + (long) (count - 1) * keyWidth;
    checkArgument(keyRecords <= end, "Truncated block");
    var keyBytes = count == 1 ? 0 : offsetAt(source, (int) keyRecords - keyWidth, keyWidth);
    var valueEnds = keyRecords + keyBytes;
    checkArgument(keyBytes >= 0 && valueEnds <= end, "Truncated block");
    var values = stride ? valueEnds : valueEnds + (long) count * valueWidth;
    checkArgument(values <= end, "Truncated block");
    var valueBytes = end - (int) values;
    if (stride) {
      checkArgument(valueBytes % count == 0, "Invalid value size");
    } else {
      checkArgument(
          offsetAt(source, (int) values - valueWidth, valueWidth) == valueBytes,
          "Invalid value size");
    }
    return new Block(
        index,
        first,
        count,
        start,
        end,
        keyEnds,
        keyWidth,
        (int) keyRecords,
        keyBytes,
        (int) valueEnds,
        valueWidth,
        (int) values,
        stride,
        stride ? valueBytes / count : 0);
  }

  Block blockOf(int ordinal) {
    return block(blockForOrdinal(ordinal));
  }

  /** Start of the key record of the entry in the given slot, which must be greater than 0. */
  int keyRecordStart(Block block, int slot) {
    return block.keyRecords
        + (slot == 1
            ? 0
            : offsetAt(source, block.keyEnds + (slot - 2) * block.keyWidth, block.keyWidth));
  }

  int keyRecordEnd(Block block, int slot) {
    var end = offsetAt(source, block.keyEnds + (slot - 1) * block.keyWidth, block.keyWidth);
    checkArgument(end <= block.keyBytes, "Invalid key record");
    return block.keyRecords + end;
  }

  int valueStart(Block block, int slot) {
    if (block.stride) {
      return block.values + slot * block.valueSize;
    }
    return block.values
        + (slot == 0
            ? 0
            : offsetAt(source, block.valueEnds + (slot - 1) * block.valueWidth, block.valueWidth));
  }

  int valueEnd(Block block, int slot) {
    if (block.stride) {
      return block.values + (slot + 1) * block.valueSize;
    }
    var end =
        block.values
            + offsetAt(source, block.valueEnds + slot * block.valueWidth, block.valueWidth);
    checkArgument(end <= block.end, "Invalid value end");
    return end;
  }

  // Keys

  /**
   * Writes the encoded key of the entry in the given slot to the start of {@code target}, which
   * must have a capacity of at least {@link IndexImpl#MAX_KEY_BYTES}, and returns its length.
   *
   * <p>Starts at the nearest preceding key record that does not retain a prefix, or at the first
   * key of the block, and applies the key records up to the requested one.
   */
  int encodedKey(Block block, int slot, ByteBuffer target) {
    target.clear();
    var restart = slot;
    while (restart > 0 && varIntAt(source, keyRecordStart(block, restart)) != 0) {
      restart--;
    }
    var length = 0;
    if (restart == 0) {
      var start = firstKeyStart(block.index);
      length = firstKeyEnd(block.index) - start;
      checkArgument(length <= IndexImpl.MAX_KEY_BYTES, "Invalid first key");
      target.put(0, source, start, length);
      restart = 1;
    }
    for (var i = restart; i <= slot; i++) {
      length = applyKeyRecord(block, i, target, length);
    }
    return length;
  }

  /**
   * Applies the key record of the entry in the given slot to the previous key in {@code target},
   * which has the given length, and returns the length of the resulting key.
   */
  int applyKeyRecord(Block block, int slot, ByteBuffer target, int previousLength) {
    var start = keyRecordStart(block, slot);
    var end = keyRecordEnd(block, slot);
    var retained = varIntAt(source, start);
    var suffixStart = start + varIntLen(retained);
    var suffixLength = end - suffixStart;
    checkArgument(
        retained <= previousLength
            && suffixLength > 0
            && retained + suffixLength <= IndexImpl.MAX_KEY_BYTES,
        "Invalid key record");
    target.clear().put(retained, source, suffixStart, suffixLength);
    return retained + suffixLength;
  }

  /** Returns the encoded key at the given ordinal as a new array. */
  byte[] encodedKey(int ordinal) {
    var block = blockOf(ordinal);
    var slot = ordinal - block.first;
    if (slot == 0) {
      var start = firstKeyStart(block.index);
      var key = new byte[firstKeyEnd(block.index) - start];
      source.get(start, key);
      return key;
    }
    var scratch = IndexKeyBufferPool.acquire();
    try {
      var key = new byte[encodedKey(block, slot, scratch)];
      scratch.get(0, key);
      return key;
    } finally {
      IndexKeyBufferPool.release(scratch);
    }
  }

  private IndexKey decodeKey(Block block, int slot, ByteBuffer scratch) {
    if (slot == 0) {
      return firstKey(block.index);
    }
    var length = encodedKey(block, slot, scratch);
    var bytes = scratch.clear().limit(length);
    var key = requireNonNull(IndexKey.deserializeKey(bytes));
    checkArgument(!bytes.hasRemaining(), "Invalid key record");
    return key;
  }

  @Override
  IndexKey decodeKey(int ordinal) {
    var block = blockOf(ordinal);
    var slot = ordinal - block.first;
    if (slot == 0) {
      return firstKey(block.index);
    }
    var scratch = IndexKeyBufferPool.acquire();
    try {
      return decodeKey(block, slot, scratch);
    } finally {
      IndexKeyBufferPool.release(scratch);
    }
  }

  @Override
  int search(IndexKey key) {
    if (count == 0) {
      return -1;
    }
    var block = block(Math.max(0, blockForKey(key)));
    var low = block.first;
    var high = block.first + block.count - 1;
    ByteBuffer scratch = null;
    try {
      while (low <= high) {
        var mid = (low + high) >>> 1;
        var probe = cachedKey(mid);
        if (probe == null) {
          if (scratch == null) {
            scratch = IndexKeyBufferPool.acquire();
          }
          probe = memoizeKey(mid, decodeKey(block, mid - block.first, scratch));
        }
        var compare = probe.compareTo(key);
        if (compare < 0) {
          low = mid + 1;
        } else if (compare > 0) {
          high = mid - 1;
        } else {
          return mid;
        }
      }
      return -low - 1;
    } finally {
      if (scratch != null) {
        IndexKeyBufferPool.release(scratch);
      }
    }
  }

  @Override
  ByteBuffer valueBytes(int ordinal) {
    var block = blockOf(ordinal);
    var slot = ordinal - block.first;
    return source.duplicate().limit(valueEnd(block, slot)).position(valueStart(block, slot));
  }

  /**
   * Iterates sequentially. Within a block, each key only needs the previous key and its own key
   * record.
   */
  @Override
  Iterator<InternalIndexElement<V>> forward(int from, int to) {
    return new AbstractIterator<>() {
      private int next = from;
      private Block block;
      private final ByteBuffer keyBuffer = ByteBuffer.allocate(IndexImpl.MAX_KEY_BYTES);
      private int keyLength;

      @Override
      protected InternalIndexElement<V> computeNext() {
        if (next >= to) {
          return endOfData();
        }
        var ordinal = next++;
        if (block == null || ordinal >= block.first + block.count) {
          block = blockOf(ordinal);
        }
        var slot = ordinal - block.first;
        if (ordinal == from || slot == 0) {
          keyLength = encodedKey(block, slot, keyBuffer);
        } else {
          keyLength = applyKeyRecord(block, slot, keyBuffer, keyLength);
        }
        var key = cachedKey(ordinal);
        if (key == null) {
          var bytes = keyBuffer.clear().limit(keyLength);
          key = requireNonNull(IndexKey.deserializeKey(bytes));
          checkArgument(!bytes.hasRemaining(), "Invalid key record");
        }
        return element(key, ordinal);
      }
    };
  }
}
