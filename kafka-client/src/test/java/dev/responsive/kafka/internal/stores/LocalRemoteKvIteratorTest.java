/*
 * Copyright 2024 Responsive Computing, Inc.
 *
 * This source code is licensed under the Responsive Business Source License Agreement v1.0
 * available at:
 *
 * https://www.responsive.dev/legal/responsive-bsl-10
 *
 * This software requires a valid Commercial License Key for production use. Trial and commercial
 * licenses can be obtained at https://www.responsive.dev
 */

package dev.responsive.kafka.internal.stores;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.responsive.kafka.internal.utils.Result;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.hamcrest.Matchers;
import org.junit.jupiter.api.Test;

public class LocalRemoteKvIteratorTest {

  private static final long TIMESTAMP = 100L;

  @Test
  public void shouldReturnUniqueKeysLexicographicallyFromTwoSources() {
    // Given:
    final byte[] val = new byte[]{0x0};
    final Bytes k1 = Bytes.wrap(new byte[]{0x0});
    final Bytes k2 = Bytes.wrap(new byte[]{0x1});
    final Bytes k3 = Bytes.wrap(new byte[]{0x2});

    final TestKvIterator<Result<Bytes>> buffered = new TestKvIterator<>(
        List.of(k2),
        List.of(Result.value(k2, val, TIMESTAMP))
    );
    final TestKvIterator<byte[]> remote = new TestKvIterator<>(
        List.of(k1, k3),
        List.of(val, val)
    );

    // When:
    final List<Bytes> flushed = new ArrayList<>();
    new LocalRemoteKvIterator<>(buffered, remote)
        .forEachRemaining(kv -> flushed.add(kv.key));

    // Then:
    assertThat(flushed, Matchers.hasSize(3));
    assertThat(flushed, Matchers.hasItems(k1, k2, k3));
  }

  @Test
  public void shouldReturnLocalOnConflictingKeys() {
    // Given:
    final byte[] valLocal = new byte[]{0x0};
    final byte[] valRemote = new byte[]{0x1};

    final Bytes k1 = Bytes.wrap(new byte[]{0x0});
    final Bytes k2 = Bytes.wrap(new byte[]{0x1});

    final TestKvIterator<Result<Bytes>> buffered = new TestKvIterator<>(
        List.of(k1, k2),
        List.of(Result.value(k1, valLocal, TIMESTAMP), Result.value(k2, valLocal, TIMESTAMP))
    );
    final TestKvIterator<byte[]> remote = new TestKvIterator<>(
        List.of(k1, k2),
        List.of(valRemote, valRemote)
    );

    // When:
    final List<byte[]> flushed = new ArrayList<>();
    new LocalRemoteKvIterator<>(buffered, remote)
        .forEachRemaining(kv -> flushed.add(kv.value));

    // Then:
    assertThat(flushed, Matchers.hasSize(2));
    assertThat(flushed, Matchers.hasItems(valLocal, valLocal));
  }

  @Test
  public void shouldIgnoreTombstoneWithNoRemoteMatch() {
    // Given:
    final byte[] valRemote = new byte[]{0x1};

    final Bytes k1 = Bytes.wrap(new byte[]{0x0});
    final Bytes k2 = Bytes.wrap(new byte[]{0x1});

    final TestKvIterator<Result<Bytes>> buffered = new TestKvIterator<>(
        List.of(k1),
        List.of(Result.tombstone(k1, TIMESTAMP))
    );
    final TestKvIterator<byte[]> remote = new TestKvIterator<>(
        List.of(k2),
        List.of(valRemote)
    );

    // When:
    final List<Bytes> flushed = new ArrayList<>();
    new LocalRemoteKvIterator<>(buffered, remote)
        .forEachRemaining(kv -> flushed.add(kv.key));

    // Then:
    assertThat(flushed, Matchers.hasSize(1));
    assertThat(flushed, Matchers.hasItems(k2));
  }

  @Test
  public void shouldIgnoreRemoteValueWithLocalTombstone() {
    // Given:
    final byte[] valRemote = new byte[]{0x1};

    final Bytes k1 = Bytes.wrap(new byte[]{0x0});
    final Bytes k2 = Bytes.wrap(new byte[]{0x1});

    final TestKvIterator<Result<Bytes>> buffered = new TestKvIterator<>(
        List.of(k1),
        List.of(Result.tombstone(k1, TIMESTAMP))
    );
    final TestKvIterator<byte[]> remote = new TestKvIterator<>(
        List.of(k1, k2),
        List.of(valRemote, valRemote)
    );

    // When:
    final List<Bytes> flushed = new ArrayList<>();
    new LocalRemoteKvIterator<>(buffered, remote)
        .forEachRemaining(kv -> flushed.add(kv.key));

    // Then:
    assertThat(flushed, Matchers.hasSize(1));
    assertThat(flushed, Matchers.hasItems(k2));
  }

  @Test
  public void shouldIterateLocalOnlyWithTombstones() {
    // Given:
    final byte[] val = new byte[]{0x0};
    final Bytes k1 = Bytes.wrap(new byte[]{0x0});
    final Bytes k2 = Bytes.wrap(new byte[]{0x1});
    final Bytes k3 = Bytes.wrap(new byte[]{0x2});

    final TestKvIterator<Result<Bytes>> buffered = new TestKvIterator<>(
        List.of(k1, k2, k3),
        List.of(
            Result.value(k1, val, TIMESTAMP),
            Result.tombstone(k2, TIMESTAMP),
            Result.value(k3, val, TIMESTAMP))
    );
    final TestKvIterator<byte[]> remote = new TestKvIterator<>(List.of(), List.of());

    // When:
    final List<Bytes> flushed = new ArrayList<>();
    new LocalRemoteKvIterator<>(buffered, remote)
        .forEachRemaining(kv -> flushed.add(kv.key));

    // Then:
    assertThat(flushed, Matchers.hasSize(2));
    assertThat(flushed, Matchers.hasItems(k1, k3));
  }

  @Test
  public void shouldIterateRemoteOnly() {
    // Given:
    final byte[] val = new byte[]{0x0};
    final Bytes k1 = Bytes.wrap(new byte[]{0x0});
    final Bytes k2 = Bytes.wrap(new byte[]{0x1});
    final Bytes k3 = Bytes.wrap(new byte[]{0x2});

    final TestKvIterator<Result<Bytes>> buffered = new TestKvIterator<>(List.of(), List.of());
    final TestKvIterator<byte[]> remote = new TestKvIterator<>(
        List.of(k1, k2, k3),
        List.of(val, val, val)
    );

    // When:
    final List<Bytes> flushed = new ArrayList<>();
    new LocalRemoteKvIterator<>(buffered, remote)
        .forEachRemaining(kv -> flushed.add(kv.key));

    // Then:
    assertThat(flushed, Matchers.hasSize(3));
    assertThat(flushed, Matchers.hasItems(k1, k2, k3));
  }

  @Test
  public void shouldSkipLongLocalOnlyTombstoneRun() {
    final List<Bytes> keys = new ArrayList<>();
    final List<Result<Bytes>> values = new ArrayList<>();
    for (int i = 0; i < 100_000; i++) {
      final Bytes key = intKey(i);
      keys.add(key);
      values.add(Result.tombstone(key, TIMESTAMP));
    }
    final var iterator = new LocalRemoteKvIterator<>(
        new TestKvIterator<>(keys, values), new TestKvIterator<>(List.of(), List.of()));

    assertFalse(iterator.hasNext());
    assertFalse(iterator.hasNext());
    assertNull(iterator.next());
    iterator.close();
  }

  @Test
  public void shouldSkipLongMixedTombstoneRunAndPreservePeekAndOrder() {
    final byte[] localValue = {1};
    final byte[] remoteValue = {2};
    final List<Bytes> keys = new ArrayList<>();
    final List<Result<Bytes>> values = new ArrayList<>();
    final List<Bytes> remoteKeys = new ArrayList<>();
    final List<byte[]> remoteValues = new ArrayList<>();
    for (int i = 0; i < 100_000; i++) {
      final Bytes key = intKey(i);
      keys.add(key);
      values.add(Result.tombstone(key, TIMESTAMP));
      if (i % 2 == 0) {
        remoteKeys.add(key);
        remoteValues.add(remoteValue);
      }
    }
    final Bytes localKey = intKey(100_000);
    final Bytes remoteKey = intKey(100_001);
    keys.add(localKey);
    values.add(Result.value(localKey, localValue, TIMESTAMP));
    remoteKeys.add(remoteKey);
    remoteValues.add(remoteValue);
    final var iterator = new LocalRemoteKvIterator<>(
        new TestKvIterator<>(keys, values), new TestKvIterator<>(remoteKeys, remoteValues));

    assertTrue(iterator.hasNext());
    assertEquals(localKey, iterator.peekNextKey());
    assertEquals(localKey, iterator.peekNextKey());
    assertTrue(iterator.hasNext());
    final var local = iterator.next();
    assertEquals(localKey, local.key);
    assertArrayEquals(localValue, local.value);
    iterator.close();
    assertEquals(remoteKey, iterator.peekNextKey());
    final var remote = iterator.next();
    assertEquals(remoteKey, remote.key);
    assertArrayEquals(remoteValue, remote.value);
    assertFalse(iterator.hasNext());
  }

  @Test
  public void shouldPreserveRemoteDuplicatesBeforeLocalTombstone() {
    final Bytes key = intKey(0);
    final Bytes nextKey = intKey(1);
    final byte[] value = {3};
    final var iterator = new LocalRemoteKvIterator<>(
        new TestKvIterator<>(List.of(key), List.of(Result.tombstone(key, TIMESTAMP))),
        new TestKvIterator<>(List.of(key, key, nextKey), List.of(value, value, value)),
        true);

    assertEquals(key, iterator.peekNextKey());
    assertEquals(key, iterator.next().key);
    assertEquals(key, iterator.next().key);
    assertEquals(nextKey, iterator.next().key);
    assertFalse(iterator.hasNext());
  }

  private static Bytes intKey(final int value) {
    return Bytes.wrap(ByteBuffer.allocate(Integer.BYTES).putInt(value).array());
  }

  private static class TestKvIterator<T> implements KeyValueIterator<Bytes, T> {

    private final List<Bytes> keys;
    private final List<T> val;
    private int idx = 0;

    public TestKvIterator(final List<Bytes> keys, final List<T> val) {
      if (keys.size() != val.size()) {
        throw new IllegalArgumentException();
      }
      this.keys = keys;
      this.val = val;
    }

    @Override
    public void close() {
    }

    @Override
    public Bytes peekNextKey() {
      return keys.get(idx);
    }

    @Override
    public boolean hasNext() {
      return idx < keys.size();
    }

    @Override
    public KeyValue<Bytes, T> next() {
      return new KeyValue<>(keys.get(idx), val.get(idx++));
    }
  }

}