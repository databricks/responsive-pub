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

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.datastax.oss.driver.api.core.cql.BoundStatement;
import dev.responsive.kafka.internal.db.CassandraClient;
import dev.responsive.kafka.internal.db.CassandraFactTable;
import dev.responsive.kafka.internal.metrics.ResponsiveRestoreListener;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.processor.internals.GlobalProcessorContextImpl;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class GlobalOperationsTest {

  private static final Bytes KEY = Bytes.wrap(new byte[]{1});
  private static final byte[] VALUE = new byte[]{2};

  // Cassandra is mocked to inspect the timestamps sent at its boundary without a server.
  private final CassandraClient client = mock(CassandraClient.class);
  private final CassandraFactTable table = mock(CassandraFactTable.class);
  private final GlobalProcessorContextImpl context = mock(GlobalProcessorContextImpl.class);
  private final BoundStatement insert = mock(BoundStatement.class);
  private final BoundStatement delete = mock(BoundStatement.class);
  private final BoundStatement offset = mock(BoundStatement.class);
  private final AtomicLong clock = new AtomicLong(5_000L);
  private GlobalOperations operations;

  @BeforeEach
  void before() {
    when(insert.setQueryTimestamp(anyLong())).thenReturn(insert);
    when(delete.setQueryTimestamp(anyLong())).thenReturn(delete);
    when(offset.setQueryTimestamp(anyLong())).thenReturn(offset);
    when(table.insert(anyInt(), any(), any(), anyLong())).thenReturn(insert);
    when(table.delete(anyInt(), any())).thenReturn(delete);
    when(table.setOffset(anyInt(), anyLong())).thenReturn(offset);
    operations = new GlobalOperations(
        "store", new TopicPartition("global", 0), mock(ResponsiveRestoreListener.class),
        context, client, table, clock::get);
  }

  @Test
  void shouldUseOneTimestampForPutAndOffset() {
    operations.put(KEY, VALUE);

    verify(insert).setQueryTimestamp(5_000L);
    verify(offset).setQueryTimestamp(5_000L);
    verify(client).execute(insert);
    verify(client).execute(offset);
  }

  @Test
  void shouldAdvanceTimestampsWhenClockStallsOrMovesBackwards() {
    operations.put(KEY, VALUE);
    operations.delete(KEY);
    clock.set(4_000L);
    operations.put(KEY, VALUE);

    final var ordered = inOrder(insert, delete, offset);
    ordered.verify(insert).setQueryTimestamp(5_000L);
    ordered.verify(offset).setQueryTimestamp(5_000L);
    ordered.verify(delete).setQueryTimestamp(5_001L);
    ordered.verify(offset).setQueryTimestamp(5_001L);
    ordered.verify(insert).setQueryTimestamp(5_002L);
    ordered.verify(offset).setQueryTimestamp(5_002L);
  }

  @Test
  void shouldCaptureDeleteTimestampBeforeReadingValue() {
    when(table.get(anyInt(), any(), anyLong())).thenAnswer(invocation -> {
      clock.set(9_000L);
      return VALUE;
    });
    operations.delete(KEY);

    verify(delete).setQueryTimestamp(5_000L);
    verify(offset).setQueryTimestamp(5_000L);
  }

  @Test
  void shouldCaptureRestoreTimestampBeforeReadingOffset() {
    when(table.lastWrittenOffset(0)).thenAnswer(invocation -> {
      clock.set(9_000L);
      return -1L;
    });
    operations.restoreBatch(List.of(new ConsumerRecord<>("global", 0, 10L, KEY.get(), VALUE)));

    verify(insert).setQueryTimestamp(5_000L);
    verify(offset).setQueryTimestamp(5_000L);
  }
}
