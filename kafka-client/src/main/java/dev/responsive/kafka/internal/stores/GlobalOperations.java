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

import static dev.responsive.kafka.internal.config.InternalSessionConfigs.loadSessionClients;
import static dev.responsive.kafka.internal.db.partitioning.TablePartitioner.defaultPartitioner;

import dev.responsive.kafka.api.config.ResponsiveConfig;
import dev.responsive.kafka.api.stores.ResponsiveKeyValueParams;
import dev.responsive.kafka.internal.db.CassandraClient;
import dev.responsive.kafka.internal.db.CassandraFactTable;
import dev.responsive.kafka.internal.db.RemoteTableSpecFactory;
import dev.responsive.kafka.internal.metrics.ResponsiveRestoreListener;
import dev.responsive.kafka.internal.utils.SessionClients;
import java.util.Collection;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.processor.StateStoreContext;
import org.apache.kafka.streams.processor.internals.GlobalProcessorContextImpl;
import org.apache.kafka.streams.state.KeyValueIterator;

public class GlobalOperations implements KeyValueOperations {

  private static final long ALL_VALID_TS = -1L; // Global stores don't support TTL
  private static final int IGNORED_PARTITION = -1; // Global stores ignored partitions
  private static final AtomicLong LAST_WRITE_TIMESTAMP = new AtomicLong(Long.MIN_VALUE);

  private final String storeName;
  private final TopicPartition changelog;
  private final ResponsiveRestoreListener restoreListener;

  private final GlobalProcessorContextImpl context;
  private final CassandraClient client;
  private final CassandraFactTable table;
  private final LongSupplier clockMicros;
  private final AtomicLong lastWriteTimestamp;

  public static GlobalOperations create(
      final StateStoreContext storeContext,
      final ResponsiveKeyValueParams params,
      final Optional<TtlResolver<?, ?>> ttlResolver
  ) throws InterruptedException, TimeoutException {

    if (ttlResolver.isPresent()) {
      throw new UnsupportedOperationException("Global stores are not yet compatible with ttl");
    }

    final var context = (GlobalProcessorContextImpl) storeContext;

    // Save this so we don't have to rebuild the config map on every access
    final var appConfigs = storeContext.appConfigs();
    final TopicPartition changelogTopic = new TopicPartition(context.topic(), 0);

    final SessionClients sessionClients = loadSessionClients(appConfigs);
    final var client = sessionClients.cassandraClient();
    final var spec = RemoteTableSpecFactory.fromKVParams(
        params,
        defaultPartitioner(),
        ttlResolver,
        ResponsiveConfig.responsiveConfig(appConfigs)
    );

    final var table = client.globalFactory().create(spec);
    table.init(IGNORED_PARTITION);

    return new GlobalOperations(
        params.name().kafkaName(),
        changelogTopic,
        sessionClients.restoreListener(),
        context,
        client,
        table
    );
  }

  public GlobalOperations(
      final String storeName,
      final TopicPartition changelog,
      final ResponsiveRestoreListener restoreListener,
      final GlobalProcessorContextImpl context,
      final CassandraClient client,
      final CassandraFactTable table
  ) {
    this(storeName, changelog, restoreListener, context, client, table,
        () -> TimeUnit.MILLISECONDS.toMicros(System.currentTimeMillis()), LAST_WRITE_TIMESTAMP);
  }

  // Visible for testing
  GlobalOperations(
      final String storeName,
      final TopicPartition changelog,
      final ResponsiveRestoreListener restoreListener,
      final GlobalProcessorContextImpl context,
      final CassandraClient client,
      final CassandraFactTable table,
      final LongSupplier clockMicros
  ) {
    this(storeName, changelog, restoreListener, context, client, table, clockMicros,
        new AtomicLong(Long.MIN_VALUE));
  }

  // Visible for testing
  GlobalOperations(
      final String storeName,
      final TopicPartition changelog,
      final ResponsiveRestoreListener restoreListener,
      final GlobalProcessorContextImpl context,
      final CassandraClient client,
      final CassandraFactTable table,
      final LongSupplier clockMicros,
      final AtomicLong lastWriteTimestamp
  ) {
    this.storeName = storeName;
    this.changelog = changelog;
    this.restoreListener = restoreListener;
    this.context = context;
    this.client = client;
    this.table = table;
    this.clockMicros = clockMicros;
    this.lastWriteTimestamp = lastWriteTimestamp;
  }

  // Capture before remote calls so a delayed write cannot supersede a later captured write.
  // This is not a fence: pauses before capture, clock skew and tombstone GC still matter.
  private long nextWriteTimestamp() {
    final long nowMicros = clockMicros.getAsLong();
    return lastWriteTimestamp.updateAndGet(previous -> Math.max(nowMicros, previous + 1));
  }

  @Override
  public void put(final Bytes key, final byte[] value) {
    final long writeTimestamp = nextWriteTimestamp();
    put(key, value, context.partition(), context.offset(), context.timestamp(), writeTimestamp);
  }

  private void put(
      final Bytes key,
      final byte[] value,
      final int partition,
      final long offset,
      final long timestamp,
      final long writeTimestamp
  ) {
    client.execute(table.insert(IGNORED_PARTITION, key, value, timestamp)
        .setQueryTimestamp(writeTimestamp));
    client.execute(table.setOffset(partition, offset).setQueryTimestamp(writeTimestamp));
  }

  @Override
  public byte[] delete(final Bytes key) {
    final long writeTimestamp = nextWriteTimestamp();
    return delete(key, context.partition(), context.offset(), writeTimestamp);
  }

  private byte[] delete(
      final Bytes key,
      final int partition,
      final long offset,
      final long writeTimestamp
  ) {
    final byte[] bytes = get(key);
    client.execute(table.delete(IGNORED_PARTITION, key).setQueryTimestamp(writeTimestamp));
    client.execute(table.setOffset(partition, offset).setQueryTimestamp(writeTimestamp));
    return bytes;
  }

  @Override
  public byte[] get(final Bytes key) {
    return table.get(IGNORED_PARTITION, key, ALL_VALID_TS);
  }

  @Override
  public KeyValueIterator<Bytes, byte[]> range(final Bytes from, final Bytes to) {
    return table.range(IGNORED_PARTITION, from, to, ALL_VALID_TS);
  }

  @Override
  public KeyValueIterator<Bytes, byte[]> reverseRange(final Bytes from, final Bytes to) {
    throw new UnsupportedOperationException("Not yet implemented");
  }

  @Override
  public KeyValueIterator<Bytes, byte[]> all() {
    return table.all(IGNORED_PARTITION, ALL_VALID_TS);
  }

  @Override
  public KeyValueIterator<Bytes, byte[]> reverseAll() {
    throw new UnsupportedOperationException("Not yet implemented");
  }

  @Override
  public long approximateNumEntries() {
    return client.count(table.name(), IGNORED_PARTITION);
  }

  @Override
  public void close() {
    restoreListener.onStoreClosed(changelog, storeName);
  }

  @Override
  public <PS extends Serializer<P>, P> KeyValueIterator<Bytes, byte[]> prefix(
      final P prefix,
      final PS prefixKeySerializer
  ) {
    throw new UnsupportedOperationException("Prefix scans on global tables is not yet supported.");
  }

  @Override
  public void restoreBatch(final Collection<ConsumerRecord<byte[], byte[]>> records) {
    for (final var rec : records) {
      final long writeTimestamp = nextWriteTimestamp();
      // We should consider using the same strategy we use in the
      // ResponsiveRestoreConsumer and just seek to where we need to
      // start from instead of skipping records - this is just less wiring
      // code for now and the number of records to skip is pretty minimal
      // (limited by the number of records committed between a single window
      // of auto.commit.interval.ms) unlike the changelog equivalent which
      // always restores from scratch
      final int partition = rec.partition();
      final long offset = table.lastWrittenOffset(partition);
      if (rec.offset() < offset) {
        // The check does not fence concurrent writers; it only avoids replaying older records.
        continue;
      }

      if (rec.value() == null) {
        delete(new Bytes(rec.key()), rec.partition(), rec.offset(), writeTimestamp);
      } else {
        put(new Bytes(rec.key()), rec.value(), rec.partition(), rec.offset(), rec.timestamp(),
            writeTimestamp);
      }
    }
  }

}
