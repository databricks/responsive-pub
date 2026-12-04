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

import dev.responsive.kafka.internal.utils.Iterators;
import dev.responsive.kafka.internal.utils.Result;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.state.KeyValueIterator;

/**
 * This class stitches together a remote Cassandra store with a local
 * {@link CommitBuffer} of uncommitted data such that the local data
 * takes precedence over the remote store as the source of truth. This
 * class also "resolves" tombstones in the buffer so that remote data
 * that is deleted is not returned.
 *
 * <p>It is expected that both input iterators return data in the same
 * order (ascending).
 *
 * @implNote this class is kept package private in this package opposed
 *           to moving it into {@link Iterators} since
 *           it requires detailed knowledge about {@link CommitBuffer} and
 *           the way that it works
 */
class LocalRemoteKvIterator<K extends Comparable<K>> implements KeyValueIterator<K, byte[]> {

  private final KeyValueIterator<K, Result<K>> buffered;
  private final KeyValueIterator<K, byte[]> remote;

  // whether the underlying state store can have multiple values for the same key
  private final boolean retainDuplicates;

  private KeyValue<K, byte[]> next;

  public LocalRemoteKvIterator(
      final KeyValueIterator<K, Result<K>> buffered,
      final KeyValueIterator<K, byte[]> remote
  ) {
    this(buffered, remote, false);
  }

  public LocalRemoteKvIterator(
      final KeyValueIterator<K, Result<K>> buffered,
      final KeyValueIterator<K, byte[]> remote,
      final boolean retainDuplicates
  ) {
    this.remote = remote;
    this.buffered = buffered;
    this.retainDuplicates = retainDuplicates;
    next = null;
  }

  @Override
  public void close() {
    // do nothing
  }

  @Override
  public K peekNextKey() {
    if (next == null) {
      cache();
    }

    return next.key;
  }

  @Override
  public boolean hasNext() {
    cache();
    return next != null;
  }

  @Override
  public KeyValue<K, byte[]> next() {
    cache();

    final KeyValue<K, byte[]> result = next;
    next = null;
    return result;
  }

  private void cache() {
    if (next == null) {
      next = advance();
    }
  }

  private KeyValue<K, byte[]> advance() {
    while (remote.hasNext() || buffered.hasNext()) {
      if (!remote.hasNext()) {
        final KeyValue<K, Result<K>> result = buffered.next();
        if (!result.value.isTombstone) {
          return new KeyValue<>(result.key, result.value.value);
        }
        continue;
      }

      if (!buffered.hasNext()) {
        return remote.next();
      }

      final K cachedKey = buffered.peekNextKey();
      final K remoteKey = remote.peekNextKey();
      final int comparison = remoteKey.compareTo(cachedKey);
      if (comparison < 0 || (comparison == 0 && retainDuplicates)) {
        return remote.next();
      } else if (comparison == 0) {
        // The buffered value supersedes the remote value, including for tombstones.
        remote.next();
      }

      final KeyValue<K, Result<K>> result = buffered.next();
      if (!result.value.isTombstone) {
        return new KeyValue<>(result.key, result.value.value);
      }
    }
    return null;
  }
}
