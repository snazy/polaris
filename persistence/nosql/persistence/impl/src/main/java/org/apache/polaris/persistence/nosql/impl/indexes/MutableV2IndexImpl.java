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

import com.google.common.collect.AbstractIterator;
import com.google.common.collect.Iterators;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.NavigableMap;
import java.util.TreeMap;
import org.apache.polaris.persistence.nosql.api.index.IndexKey;
import org.apache.polaris.persistence.nosql.api.index.IndexValueSerializer;
import org.apache.polaris.persistence.nosql.api.obj.ObjRef;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;

/**
 * Mutable view of a version 2 serialized index.
 *
 * <p>Changes are kept in an ordered map on top of the read-only base index, which is never
 * modified. Serialization copies the blocks of the base index without changes and re-encodes only
 * the blocks with changes, see {@link V2IndexWriter}. Until the index is modified, the serialized
 * form is the original serialized form, which is a version 1 index for {@link #fromVersion1}.
 */
final class MutableV2IndexImpl<V> implements IndexSpi<V> {
  /** A change, {@code element} is {@code null} for an entry that has been removed. */
  private record Change<V>(@Nullable InternalIndexElement<V> element) {}

  private final ReadOnlyV2IndexImpl<V> base;

  /** The serialized form of the index before any modification. */
  private final ByteBuffer original;

  private final V2IndexFormat.Options options;
  private final NavigableMap<IndexKey, Change<V>> changes = new TreeMap<>();
  private int count;
  private boolean modified;
  private ObjRef objRef;
  private V2IndexWriter.Prepared<V> prepared;
  private List<IndexKey> keys;

  MutableV2IndexImpl(ReadOnlyV2IndexImpl<V> base) {
    this(base, V2IndexFormat.DEFAULT);
  }

  MutableV2IndexImpl(ReadOnlyV2IndexImpl<V> base, V2IndexFormat.Options options) {
    this(base, options, base.serialize());
  }

  private MutableV2IndexImpl(
      ReadOnlyV2IndexImpl<V> base, V2IndexFormat.Options options, ByteBuffer original) {
    this.base = requireNonNull(base);
    this.original = original;
    this.options = requireNonNull(options);
    this.count = base.count;
    this.objRef = base.getObjId();
  }

  /**
   * Returns a modifiable version 2 view of a serialized version 1 index. The view serializes to the
   * version 1 bytes until it is modified.
   */
  static <V> MutableV2IndexImpl<V> fromVersion1(
      ByteBuffer serialized, IndexValueSerializer<V> serializer) {
    var version1 = new ReadOnlyIndexImpl<>(serialized, serializer);
    var base = new ReadOnlyV2IndexImpl<>(V2IndexWriter.write(version1, serializer), serializer);
    return new MutableV2IndexImpl<>(base, V2IndexFormat.DEFAULT, version1.serialize());
  }

  private void changed() {
    modified = true;
    prepared = null;
    keys = null;
  }

  // Lookups

  @Override
  public @Nullable InternalIndexElement<V> getElement(@NonNull IndexKey key) {
    var change = changes.get(key);
    return change == null ? base.getElement(key) : change.element();
  }

  @Override
  public @Nullable V get(@NonNull IndexKey key) {
    var element = getElement(key);
    return element == null ? null : element.valueNullable();
  }

  @Override
  public boolean containsElement(@NonNull IndexKey key) {
    return getElement(key) != null;
  }

  @Override
  public boolean contains(@NonNull IndexKey key) {
    var element = getElement(key);
    return element != null && element.hasValue();
  }

  @Override
  public boolean hasElements() {
    return count != 0;
  }

  @Override
  public @Nullable IndexKey first() {
    var iterator = elementIterator();
    return iterator.hasNext() ? iterator.next().key() : null;
  }

  @Override
  public @Nullable IndexKey last() {
    var iterator = reverseElementIterator();
    return iterator.hasNext() ? iterator.next().key() : null;
  }

  @Override
  public List<IndexKey> asKeyList() {
    if (changes.isEmpty()) {
      return base.asKeyList();
    }
    if (keys == null) {
      var list = new ArrayList<IndexKey>(count);
      elementIterator().forEachRemaining(e -> list.add(e.key()));
      keys = List.copyOf(list);
    }
    return keys;
  }

  // Iteration

  @Override
  public @NonNull Iterator<InternalIndexElement<V>> elementIterator(
      @Nullable IndexKey lower, @Nullable IndexKey higher, boolean prefetch) {
    var prefix = lower != null && lower.equals(higher);
    var baseIterator = base.elementIterator(lower, higher, prefetch);
    var range = lower == null ? changes : changes.tailMap(lower, true);
    if (higher != null && !prefix) {
      range = range.headMap(higher, true);
    }
    return merge(baseIterator, range, prefix ? lower : null, false);
  }

  @Override
  public @NonNull Iterator<InternalIndexElement<V>> reverseElementIterator(
      @Nullable IndexKey lower, @Nullable IndexKey higher, boolean prefetch) {
    var baseIterator = base.reverseElementIterator(lower, higher, prefetch);
    var range = higher == null ? changes : changes.headMap(higher, true);
    if (lower != null) {
      range = range.tailMap(lower, true);
    }
    return merge(baseIterator, range.descendingMap(), null, true);
  }

  /**
   * Merges the entries of the base index with the changes, both in the same order. The changes take
   * precedence over the entries of the base index with the same key.
   */
  private static <V> Iterator<InternalIndexElement<V>> merge(
      Iterator<InternalIndexElement<V>> baseIterator,
      NavigableMap<IndexKey, Change<V>> changes,
      @Nullable IndexKey prefix,
      boolean reverse) {
    var original = Iterators.peekingIterator(baseIterator);
    var updates = Iterators.peekingIterator(changes.entrySet().iterator());
    return new AbstractIterator<>() {
      @Override
      protected InternalIndexElement<V> computeNext() {
        while (true) {
          if (updates.hasNext() && prefix != null && !updates.peek().getKey().startsWith(prefix)) {
            // Changes are not limited by a prefix
            while (updates.hasNext()) {
              updates.next();
            }
          }
          if (!updates.hasNext()) {
            return original.hasNext() ? original.next() : endOfData();
          }
          var compare =
              original.hasNext() ? original.peek().key().compareTo(updates.peek().getKey()) : 1;
          if (reverse && original.hasNext()) {
            compare = -compare;
          }
          if (compare < 0) {
            return original.next();
          }
          if (compare == 0) {
            original.next();
          }
          var element = updates.next().getValue().element();
          if (element != null) {
            return element;
          }
        }
      }
    };
  }

  // Mutators

  @Override
  public AddResult add(@NonNull InternalIndexElement<V> element) {
    var key = element.key();
    checkArgument(key.serializedSize() <= IndexImpl.MAX_KEY_BYTES, "Key too large");
    var previous = getElement(key);
    changes.put(key, new Change<>(element));
    changed();
    if (previous == null) {
      count++;
      return AddResult.NEW_KEY;
    }
    return previous.hasValue() ? AddResult.UPDATED : AddResult.UPDATED_NO_VALUE;
  }

  @Override
  public boolean remove(@NonNull IndexKey key) {
    if (!containsElement(key)) {
      return false;
    }
    if (base.containsElement(key)) {
      changes.put(key, new Change<>(null));
    } else {
      changes.remove(key);
    }
    count--;
    changed();
    return true;
  }

  // Serialization

  private List<V2IndexWriter.Change<V>> writerChanges() {
    var list = new ArrayList<V2IndexWriter.Change<V>>(changes.size());
    changes.forEach((key, change) -> list.add(new V2IndexWriter.Change<>(key, change.element())));
    return list;
  }

  private V2IndexWriter.Prepared<V> prepare() {
    if (prepared == null) {
      prepared = V2IndexWriter.prepare(base, writerChanges(), options);
    }
    return prepared;
  }

  @Override
  public int estimatedSerializedSize() {
    if (!modified) {
      return original.remaining();
    }
    return changes.isEmpty() ? base.estimatedSerializedSize() : prepare().serializedSize();
  }

  @Override
  public @NonNull ByteBuffer serialize() {
    if (!modified) {
      return original.duplicate();
    }
    return changes.isEmpty() ? base.serialize() : prepare().serialize();
  }

  @Override
  public List<IndexSpi<V>> splitByTargetSize(long targetSerializedSize) {
    checkArgument(
        targetSerializedSize > 0,
        "Target serialized size %s must be greater than 0",
        targetSerializedSize);
    if (count == 0) {
      return List.of();
    }
    if (count == 1 || estimatedSerializedSize() <= targetSerializedSize) {
      return List.of(this);
    }
    var parts = V2IndexWriter.split(base, writerChanges(), options, targetSerializedSize);
    var result = new ArrayList<IndexSpi<V>>(parts.size());
    for (var bytes : parts) {
      var part =
          new MutableV2IndexImpl<>(new ReadOnlyV2IndexImpl<>(bytes, base.serializer), options);
      part.modified = true;
      result.add(part);
    }
    return result;
  }

  // Properties

  @Override
  public boolean isModified() {
    return modified;
  }

  @Override
  public boolean isLoaded() {
    return true;
  }

  @Override
  public boolean isMutable() {
    return true;
  }

  @Override
  public void prefetchIfNecessary(Iterable<IndexKey> keys) {}

  @Override
  public ObjRef getObjId() {
    return objRef;
  }

  @Override
  public IndexSpi<V> setObjId(ObjRef objRef) {
    this.objRef = objRef;
    return this;
  }

  @Override
  public List<IndexSpi<V>> stripes() {
    return List.of(this);
  }

  @Override
  public IndexSpi<V> mutableStripeForKey(IndexKey key) {
    return this;
  }
}
