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

package dev.responsive.kafka.internal.async.events;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;

import java.util.List;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.streams.processor.TaskId;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.processor.internals.ProcessorRecordContext;
import org.junit.jupiter.api.Test;

class AsyncEventTest {

  private static final TaskId TASK_ID = new TaskId(0, 0);

  @Test
  public void shouldNotTreatSiblingEventsWithIdenticalFieldsAsEqual() {
    // given: two outputs of one input record, as a flatMap fan-out produces, that share a
    // key and a record context
    final var recordContext = new ProcessorRecordContext(0L, 0L, 0, "topic", new RecordHeaders());
    final var sibling1 = newEvent("key", recordContext);
    final var sibling2 = newEvent("key", recordContext);

    // then: each event is its own entry in the bookkeeping maps
    assertThat(sibling1.equals(sibling2), is(false));
    assertThat(sibling2.equals(sibling1), is(false));
    assertThat(sibling1.equals(sibling1), is(true));
  }

  @Test
  public void shouldNotFailOnNullKeyWhenComparing() {
    // given:
    final var recordContext = new ProcessorRecordContext(0L, 0L, 0, "topic", new RecordHeaders());
    final var nullKey1 = newEvent(null, recordContext);
    final var nullKey2 = newEvent(null, recordContext);

    // then:
    assertThat(nullKey1.equals(nullKey2), is(false));
  }

  private static AsyncEvent newEvent(final String key, final ProcessorRecordContext context) {
    return new AsyncEvent(
        "event",
        new Record<>(key, "value", 0L),
        "async-processor",
        TASK_ID,
        context,
        0L,
        0L,
        () -> { },
        List.of()
    );
  }
}
