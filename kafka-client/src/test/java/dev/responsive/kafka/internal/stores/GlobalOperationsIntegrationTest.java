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

import static dev.responsive.kafka.internal.db.partitioning.TablePartitioner.defaultPartitioner;
import static dev.responsive.kafka.internal.stores.TtlResolver.NO_TTL;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Statement;
import dev.responsive.kafka.api.config.ResponsiveConfig;
import dev.responsive.kafka.api.config.StorageBackend;
import dev.responsive.kafka.api.stores.ResponsiveKeyValueParams;
import dev.responsive.kafka.internal.db.CassandraClient;
import dev.responsive.kafka.internal.db.CassandraFactTable;
import dev.responsive.kafka.internal.db.RemoteTableSpecFactory;
import dev.responsive.kafka.internal.metrics.ResponsiveRestoreListener;
import dev.responsive.kafka.testutils.ResponsiveConfigParam;
import dev.responsive.kafka.testutils.ResponsiveExtension;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.processor.internals.GlobalProcessorContextImpl;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.testcontainers.containers.CassandraContainer;

class GlobalOperationsIntegrationTest {

  @RegisterExtension
  static ResponsiveExtension EXTENSION = new ResponsiveExtension(StorageBackend.CASSANDRA);

  private static final int PARTITION = 0;
  private static final Bytes KEY = Bytes.wrap(new byte[]{1});
  private static final byte[] OLD_VALUE = new byte[]{1};
  private static final byte[] NEW_VALUE = new byte[]{2};

  private final CountDownLatch oldTimestampCaptured = new CountDownLatch(1);
  private final CountDownLatch resumeOldWriter = new CountDownLatch(1);
  private final AtomicLong newClock = new AtomicLong(2_000L);
  private final AtomicLong lastWriteTimestamp = new AtomicLong(Long.MIN_VALUE);
  private PausingClient client;
  private CassandraFactTable table;
  private GlobalProcessorContextImpl context;
  private GlobalProcessorContextImpl oldContext;
  private GlobalOperations operations;
  private GlobalOperations oldOperations;

  @BeforeEach
  void before(
      final TestInfo info,
      final CassandraContainer<?> cassandra,
      @ResponsiveConfigParam final ResponsiveConfig config
  ) throws Exception {
    final CqlSession session = CqlSession.builder()
        .addContactPoint(cassandra.getContactPoint())
        .withLocalDatacenter(cassandra.getLocalDatacenter())
        .withKeyspace("responsive_itests")
        .build();
    client = new PausingClient(session, config);
    final String name = info.getTestMethod().orElseThrow().getName() + "store";
    final var params = ResponsiveKeyValueParams.fact(name);
    table = client.globalFactory().create(RemoteTableSpecFactory.fromKVParams(
        params, defaultPartitioner(), NO_TTL, config));
    table.init(-1);
    oldContext = mock(GlobalProcessorContextImpl.class);
    when(oldContext.partition()).thenReturn(PARTITION);
    when(oldContext.timestamp()).thenReturn(1L);
    oldOperations = new GlobalOperations(
        name, new TopicPartition("global", PARTITION), mock(ResponsiveRestoreListener.class),
        oldContext, client, table, () -> 1_000L, lastWriteTimestamp);
    context = mock(GlobalProcessorContextImpl.class);
    when(context.partition()).thenReturn(PARTITION);
    when(context.timestamp()).thenReturn(1L);
    operations = new GlobalOperations(
        name, new TopicPartition("global", PARTITION), mock(ResponsiveRestoreListener.class),
        context, client, table, newClock::get, lastWriteTimestamp);
  }

  @AfterEach
  void after() {
    client.shutdown();
  }

  @Test
  void shouldApplyUpdatesInOffsetOrder() {
    put(10, KEY, OLD_VALUE);
    put(20, KEY, NEW_VALUE);

    assertThat(operations.get(KEY), is(NEW_VALUE));
    assertThat(table.lastWrittenOffset(PARTITION), is(20L));
  }

  @Test
  void shouldAllowReplayingEarlierOffsets() {
    put(20, KEY, NEW_VALUE);
    put(10, KEY, OLD_VALUE);

    assertThat(operations.get(KEY), is(OLD_VALUE));
    assertThat(table.lastWrittenOffset(PARTITION), is(10L));
  }

  @Test
  void shouldNotOverwriteNewerValueWithADelayedPut() throws Exception {
    when(oldContext.offset()).thenReturn(10L);
    afterOldTimestampIsCaptured(
        () -> oldOperations.put(KEY, OLD_VALUE),
        () -> put(20, KEY, NEW_VALUE));

    assertThat(operations.get(KEY), is(NEW_VALUE));
    assertThat(table.lastWrittenOffset(PARTITION), is(20L));
  }

  @Test
  void shouldNotResurrectADeletedValue() throws Exception {
    newClock.set(500L);
    put(10, KEY, OLD_VALUE);
    newClock.set(2_000L);
    when(oldContext.offset()).thenReturn(10L);
    afterOldTimestampIsCaptured(
        () -> oldOperations.put(KEY, OLD_VALUE),
        () -> delete(20, KEY));

    assertThat(operations.get(KEY), nullValue());
    assertThat(table.lastWrittenOffset(PARTITION), is(20L));
  }

  @Test
  void shouldNotDeleteANewerValueWithADelayedDelete() throws Exception {
    when(oldContext.offset()).thenReturn(10L);
    afterOldTimestampIsCaptured(
        () -> oldOperations.delete(KEY),
        () -> put(20, KEY, NEW_VALUE));

    assertThat(operations.get(KEY), is(NEW_VALUE));
    assertThat(table.lastWrittenOffset(PARTITION), is(20L));
  }

  @Test
  void shouldKeepOffsetWhenDelayedRecordHasADifferentKey() throws Exception {
    final Bytes otherKey = Bytes.wrap(new byte[]{2});
    when(oldContext.offset()).thenReturn(10L);
    afterOldTimestampIsCaptured(
        () -> oldOperations.put(otherKey, OLD_VALUE),
        () -> put(20, KEY, NEW_VALUE));

    assertThat(operations.get(KEY), is(NEW_VALUE));
    assertThat(operations.get(otherKey), is(OLD_VALUE));
    assertThat(table.lastWrittenOffset(PARTITION), is(20L));
  }

  private void afterOldTimestampIsCaptured(final Runnable oldWrite, final Runnable newWrite)
      throws Exception {
    final var executor = Executors.newSingleThreadExecutor();
    try {
      final var future = executor.submit(() -> {
        client.pauseNextRequest();
        oldWrite.run();
      });
      try {
        assertTrue(oldTimestampCaptured.await(30, TimeUnit.SECONDS));
        newWrite.run();
      } finally {
        resumeOldWriter.countDown();
      }
      future.get(30, TimeUnit.SECONDS);
    } finally {
      executor.shutdownNow();
    }
  }

  private final class PausingClient extends CassandraClient {
    private final ThreadLocal<Boolean> pauseNextRequest = new ThreadLocal<>();

    private PausingClient(final CqlSession session, final ResponsiveConfig config) {
      super(session, config);
    }

    private void pauseNextRequest() {
      pauseNextRequest.set(true);
    }

    @Override
    public ResultSet execute(final Statement<?> statement) {
      if (Boolean.TRUE.equals(pauseNextRequest.get())) {
        pauseNextRequest.remove();
        oldTimestampCaptured.countDown();
        try {
          if (!resumeOldWriter.await(30, TimeUnit.SECONDS)) {
            throw new IllegalStateException("Timed out waiting to resume old writer");
          }
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new IllegalStateException(e);
        }
      }
      return super.execute(statement);
    }
  }

  private void put(final long offset, final Bytes key, final byte[] value) {
    when(context.offset()).thenReturn(offset);
    operations.put(key, value);
  }

  private void delete(final long offset, final Bytes key) {
    when(context.offset()).thenReturn(offset);
    operations.delete(key);
  }
}
