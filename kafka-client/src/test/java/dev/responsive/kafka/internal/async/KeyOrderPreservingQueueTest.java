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

package dev.responsive.kafka.internal.async;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;

import dev.responsive.kafka.internal.async.events.AsyncEvent;
import dev.responsive.kafka.internal.async.queues.KeyOrderPreservingQueue;
import dev.responsive.kafka.testutils.AsyncTestEvent;
import java.util.List;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.processor.TaskId;
import org.apache.kafka.streams.processor.api.Record;
import org.junit.jupiter.api.Test;

public class KeyOrderPreservingQueueTest {

  private static final String LOG_PREFIX = "SchedulingQueueTest:  ";
  private static final int DEFAULT_QUEUE_SIZE = Integer.MAX_VALUE;

  private final KeyOrderPreservingQueue<String> queue = new KeyOrderPreservingQueue<>(
      LOG_PREFIX, DEFAULT_QUEUE_SIZE
  );

  @Test
  public void shouldReturnNullWhenSameKeyEventIsInFlight() {
    // Given:
    queue.offer(new AsyncTestEvent("A", "a1"));
    queue.offer(new AsyncTestEvent("A", "a2"));

    // When:
    queue.poll(); // in-flight record

    // Then:
    assertNull(queue.poll());
  }

  @Test
  public void shouldReturnBlockedEventAfterKeyIsUnblocked() {
    // Given:
    queue.offer(new AsyncTestEvent("A", "a1"));
    queue.offer(new AsyncTestEvent("A", "a2"));

    queue.poll(); // remove 1st event but don't unblock it yet
    assertNull(queue.poll()); // only queued event is still blocked

    // When:
    queue.unblockKey("A");

    // Then:
    assertThat(queue.poll().inputRecord(), is(new KeyValue<>("A", "a2")));
  }

  @Test
  public void shouldBlockSameKeyEventsWhoseByteArrayKeysHaveEqualContents() {
    // Given: two distinct byte[] instances with the same contents name the same logical key
    final var byteKeyQueue = new KeyOrderPreservingQueue<byte[]>(LOG_PREFIX, DEFAULT_QUEUE_SIZE);
    byteKeyQueue.offer(newEventWithKey(new byte[]{1, 2}, "b1"));
    byteKeyQueue.offer(newEventWithKey(new byte[]{1, 2}, "b2"));

    // When: the first event is in flight and has not been finalized yet
    final AsyncEvent first = byteKeyQueue.poll();

    // Then: the second event with the same key must stay blocked until the key is unblocked
    final KeyValue<byte[], String> firstRecord = first.inputRecord();
    assertThat(firstRecord.value, is("b1"));
    assertNull(byteKeyQueue.poll());

    byteKeyQueue.unblockKey(new byte[]{1, 2});
    final KeyValue<byte[], String> secondRecord = byteKeyQueue.poll().inputRecord();
    assertThat(secondRecord.value, is("b2"));
  }

  @Test
  public void shouldProcessEventsOneAtATimeWhenKeyTypeUsesIdentityEquality() {
    // Given: instances of a key type without equals can't be matched to the other instances
    // that name the same logical key, so they can't be allowed to run concurrently
    assertEventsAreProcessedOneAtATime(new IdentityKey("k"), new IdentityKey("k"));
  }

  @Test
  public void shouldProcessEventsOneAtATimeWhenKeyTypeOverridesEqualsButNotHashCode() {
    // Given: equal keys of this type usually land in different hash buckets, so they would
    // still never be matched
    assertEventsAreProcessedOneAtATime(new EqualsOnlyKey("k"), new EqualsOnlyKey("k"));
  }

  private void assertEventsAreProcessedOneAtATime(final Object firstKey, final Object secondKey) {
    final var objectKeyQueue = new KeyOrderPreservingQueue<Object>(LOG_PREFIX, DEFAULT_QUEUE_SIZE);
    objectKeyQueue.offer(newEventWithKey(firstKey, "i1"));
    objectKeyQueue.offer(newEventWithKey(secondKey, "i2"));

    // When: the first event is in flight and has not been finalized yet
    final KeyValue<Object, String> firstRecord = objectKeyQueue.poll().inputRecord();

    // Then: the second event stays blocked until the first is finalized
    assertThat(firstRecord.value, is("i1"));
    assertNull(objectKeyQueue.poll());

    objectKeyQueue.unblockKey(firstRecord.key);
    final KeyValue<Object, String> secondRecord = objectKeyQueue.poll().inputRecord();
    assertThat(secondRecord.value, is("i2"));
  }

  // deliberately breaks the equals/hashCode contract, which is what the test is about
  @SuppressWarnings("overrides")
  private static final class EqualsOnlyKey {
    private final String name;

    private EqualsOnlyKey(final String name) {
      this.name = name;
    }

    @Override
    public boolean equals(final Object other) {
      return other instanceof EqualsOnlyKey && ((EqualsOnlyKey) other).name.equals(name);
    }
  }

  private static final class IdentityKey {
    private final String name;

    private IdentityKey(final String name) {
      this.name = name;
    }

    @Override
    public String toString() {
      return name;
    }
  }

  private static AsyncEvent newEventWithKey(final Object key, final String value) {
    return new AsyncEvent(
        "key-test ",
        new Record<>(key, value, 0L),
        "async-processor",
        new TaskId(0, 0),
        null,
        0L,
        0L,
        () -> { },
        List.of()
    );
  }

  @Test
  public void shouldReturnOnlyUnblockedEventsInFIFOOrder() {
    // Given:
    queue.offer(new AsyncTestEvent("foo", "f1"));
    queue.offer(new AsyncTestEvent("foo", "f2"));
    queue.offer(new AsyncTestEvent("bar", "b1"));
    queue.offer(new AsyncTestEvent("bar", "b2"));
    queue.offer(new AsyncTestEvent("cat", "c1"));
    queue.offer(new AsyncTestEvent("cat", "c2"));

    // Then:
    assertThat(queue.poll().inputRecord(), is(new KeyValue<>("foo", "f1")));
    assertThat(queue.poll().inputRecord(), is(new KeyValue<>("bar", "b1")));
    assertThat(queue.poll().inputRecord(), is(new KeyValue<>("cat", "c1")));
    assertNull(queue.poll());
  }

  @Test
  public void shouldReturnEventsInUnblockingOrder() {
    // Given:
    queue.offer(new AsyncTestEvent("A", "a1"));
    queue.offer(new AsyncTestEvent("B", "b1"));
    queue.offer(new AsyncTestEvent("C", "c1"));

    queue.poll();
    queue.poll();
    queue.poll();

    // When:
    queue.offer(new AsyncTestEvent("A", "a2"));
    queue.offer(new AsyncTestEvent("B", "b2"));
    queue.offer(new AsyncTestEvent("C", "c2"));

    queue.unblockKey("C");
    queue.unblockKey("B");
    queue.unblockKey("A");

    // Then:
    assertThat(queue.poll().inputRecord(), is(new KeyValue<>("C", "c2")));
    assertThat(queue.poll().inputRecord(), is(new KeyValue<>("B", "b2")));
    assertThat(queue.poll().inputRecord(), is(new KeyValue<>("A", "a2")));
    assertNull(queue.poll());
  }

  @Test
  public void shouldReturnNullWhenNothingAdded() {
    // Given:

    // Then:
    assertNull(queue.poll());
  }

  @Test
  public void shouldReturnNullAfterAllEventsPolled() {
    // Given:
    queue.offer(new AsyncTestEvent("A", "a1"));
    queue.offer(new AsyncTestEvent("A", "a2"));
    queue.offer(new AsyncTestEvent("B", "b1"));

    // When:
    queue.poll(); // polls a1
    queue.poll(); // polls b1
    queue.unblockKey("A");
    queue.poll(); // polls a2

    // Then:
    assertNull(queue.poll());
  }

  @Test
  public void shouldReturnTrueForKeyAtMaxQueueSize() {
    // Given:
    final int maxEvents = 3;
    final KeyOrderPreservingQueue<String> queue
        = new KeyOrderPreservingQueue<>(LOG_PREFIX, maxEvents);

    // When:
    queue.offer(new AsyncTestEvent("A", "a1"));
    queue.offer(new AsyncTestEvent("A", "a2"));
    queue.offer(new AsyncTestEvent("A", "a3"));

    // Then:
    assertThat(queue.keyQueueIsFull("A"), is(true));
  }

  @Test
  public void shouldReturnFalseForKeyNotAtMaxQueueSize() {
    // Given:
    final int maxEvents = 3;
    final KeyOrderPreservingQueue<String> queue
        = new KeyOrderPreservingQueue<>(LOG_PREFIX, maxEvents);

    // When:
    queue.offer(new AsyncTestEvent("A", "a1"));
    queue.offer(new AsyncTestEvent("A", "a2"));
    queue.offer(new AsyncTestEvent("A", "a3"));

    // Then:
    assertThat(queue.keyQueueIsFull("B"), is(false));
  }

  @Test
  public void shouldReturnTrueForKeyAtMaxQueueSizeIncludingInFlightEvents() {
    // Given:
    final int maxEvents = 3;
    final KeyOrderPreservingQueue<String> queue
        = new KeyOrderPreservingQueue<>(LOG_PREFIX, maxEvents);

    queue.offer(new AsyncTestEvent("A", "a1"));
    queue.offer(new AsyncTestEvent("A", "a2"));
    queue.offer(new AsyncTestEvent("A", "a3"));
    assertThat(queue.keyQueueIsFull("A"), is(true));

    // When:
    queue.poll();

    // Then:
    assertThat(queue.keyQueueIsFull("A"), is(true));
  }

  @Test
  public void shouldReturnFalseForKeyPreviouslyAtMaxQueueSize() {
    // Given:
    final int maxEvents = 3;
    final KeyOrderPreservingQueue<String> queue
        = new KeyOrderPreservingQueue<>(LOG_PREFIX, maxEvents);

    queue.offer(new AsyncTestEvent("A", "a1"));
    queue.offer(new AsyncTestEvent("A", "a2"));
    queue.offer(new AsyncTestEvent("A", "a3"));
    assertThat(queue.keyQueueIsFull("A"), is(true));

    // When:
    queue.poll();
    queue.unblockKey("A");

    // Then:
    assertThat(queue.keyQueueIsFull("A"), is(false));
  }

  @Test
  public void shouldReturnFalseFromIsFullWhenAtMaxSizeButWithDifferentKeys() {
    // Given:
    final int maxEvents = 3;
    final KeyOrderPreservingQueue<String> queue
        = new KeyOrderPreservingQueue<>(LOG_PREFIX, maxEvents);

    // When:
    queue.offer(new AsyncTestEvent("A", "a1"));
    queue.offer(new AsyncTestEvent("B", "b1"));
    queue.offer(new AsyncTestEvent("C", "c1"));

    // Then:
    assertThat(queue.keyQueueIsFull("A"), is(false));
  }

  @Test
  public void shouldThrowWhenAddingToFullQueue() {
    // Given
    final int maxEvents = 1;
    final KeyOrderPreservingQueue<String> queue
        = new KeyOrderPreservingQueue<>(LOG_PREFIX, maxEvents);
    queue.offer(new AsyncTestEvent("A", "a1"));

    assertThrows(IllegalStateException.class, () -> queue.offer(new AsyncTestEvent("A", "a2")));
  }

  @Test
  public void shouldThrowWhenUnblockingKeyThatIsNotBlocked() {
    assertThrows(IllegalStateException.class, () -> queue.unblockKey("A"));
  }

}
