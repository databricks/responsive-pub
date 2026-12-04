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
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;

import com.google.common.base.Throwables;
import dev.responsive.kafka.internal.async.AsyncProcessorId;
import dev.responsive.kafka.internal.async.AsyncThreadPool;
import dev.responsive.kafka.internal.async.FatalAsyncException;
import dev.responsive.kafka.internal.async.contexts.AsyncUserProcessorContext;
import dev.responsive.kafka.internal.async.events.AsyncEvent;
import dev.responsive.kafka.internal.async.metrics.AsyncProcessorMetricsRecorder;
import dev.responsive.kafka.internal.async.queues.FinalizingQueue;
import dev.responsive.kafka.internal.metrics.ResponsiveMetrics;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.streams.processor.TaskId;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.processor.internals.InternalProcessorContext;
import org.apache.kafka.streams.processor.internals.ProcessorRecordContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class AsyncThreadPoolTest {
  private static final String POOL_NAME = "pool";
  private static final int POOL_SIZE = 2;
  private static final int POOL_EVENT_LIMIT = 4;

  @Mock
  private AsyncUserProcessorContext<String, String> userContext;
  @Mock
  private InternalProcessorContext<String, String> originalContext;
  @Mock
  private ProcessorRecordContext recordContext;
  private final FinalizingQueue finalizingQueue0 = new FinalizingQueue("fq", 0);
  private final FinalizingQueue finalizingQueue1 = new FinalizingQueue("fq", 1);

  private AsyncThreadPool pool;

  @BeforeEach
  public void setup() {
    pool = new AsyncThreadPool(
        POOL_NAME,
        POOL_SIZE,
        POOL_EVENT_LIMIT,
        mock(ResponsiveMetrics.class)
    );
    pool.maybeInitThreadPoolMetrics();
  }

  @AfterEach
  public void teardown() {
    pool.shutdown();
  }

  @Test
  public void shouldFinalizeEventWhenFinished()
      throws InterruptedException, TimeoutException, ExecutionException {
    // given:
    final var task = new TestTask();
    final var event = newEvent(task, 0);
    task.waitLatch.countDown();

    // when:
    schedule("processor", 0, finalizingQueue0, event);

    // then:
    final Map<AsyncEvent, AsyncThreadPool.InFlightEvent> inFlight
        = pool.getInFlight("processor", new TaskId(0, 0));
    final var inFlightEvent = inFlight.get(event);
    if (inFlightEvent != null) {
      final var future = inFlightEvent.future();
      future.get(10, TimeUnit.SECONDS);
    }
    assertThat(finalizingQueue0.waitForNextFinalizableEvent(1, TimeUnit.MINUTES), is(event));
  }

  @Test
  public void shouldSetFatalExceptionWhenUnexpectedExceptionThrown() throws InterruptedException {
    // given:
    final var exception = new RuntimeException("oops");
    doThrow(exception).when(userContext).setDelegateForAsyncThread(any());
    final var task1 = new TestTask();
    final var event = newEvent(task1, 0);

    // when:
    schedule("processor", 0, finalizingQueue0, event);

    // then:
    final Instant start = Instant.now();
    Optional<Throwable> caught;
    do {
      caught = pool.checkUncaughtExceptions("processor", new TaskId(0, 0));
      if (caught.isPresent()) {
        break;
      }
      Thread.sleep(100);
    } while (Duration.between(start, Instant.now()).compareTo(Duration.ofMinutes(1)) < 0);
    assertThat(caught.isPresent(), is(true));
    assertThat(caught.get(), instanceOf(FatalAsyncException.class));
    assertThat(Throwables.getRootCause(caught.get()), is(exception));
  }

  @Test
  public void shouldCancelInFlightWhenTaskClosed() {
    // given:
    final var task1 = new TestTask();
    final var event1 = newEvent(task1, 0);
    final var task2 = new TestTask();
    final var event2 = newEvent(task2, 0);
    final var task3 = new TestTask();
    final var event3 = newEvent(task3, 0);
    schedule("processor", 0, finalizingQueue0, event1, event2, event3);
    final var taskOtherProcessor = new TestTask();
    final var eventOtherProcessor = newEvent(taskOtherProcessor, 0);
    schedule("other", 0, finalizingQueue0, eventOtherProcessor);
    final var taskOtherPartition = new TestTask();
    final var eventOtherPartition = newEvent(taskOtherPartition, 1);
    schedule("processor", 1, finalizingQueue1, eventOtherPartition);
    final var processor0InFlight = Map.copyOf(pool.getInFlight("processor", new TaskId(0, 0)));
    final var processor1InFlight = Map.copyOf(pool.getInFlight("processor", new TaskId(0, 1)));
    final var other0InFlight = Map.copyOf(pool.getInFlight("other", new TaskId(0, 0)));

    // when:
    pool.removeProcessor(AsyncProcessorId.of("processor", new TaskId(0, 0)));

    // then:
    for (final var t : List.of(task1, task2, task3, taskOtherPartition, taskOtherProcessor)) {
      t.waitLatch.countDown();
    }
    assertThat(processor0InFlight.get(event3).future().isCancelled(), is(true));
    assertThat(processor1InFlight.get(eventOtherPartition).future().isCancelled(), is(false));
    assertThat(other0InFlight.get(eventOtherProcessor).future().isCancelled(), is(false));
  }

  @Test
  public void shouldNotRaiseFatalExceptionOnCancellation() {
    // given:
    final var task1 = new TestTask();
    final var event1 = newEvent(task1, 0);
    schedule("processor", 0, finalizingQueue0, event1);

    // when:
    pool.removeProcessor(AsyncProcessorId.of("processor", new TaskId(0, 0)));

    // then:
    for (final var t : List.of(task1)) {
      t.waitLatch.countDown();
    }
    assertThat(
        pool.checkUncaughtExceptions("processor", new TaskId(0, 0)),
        is(Optional.empty())
    );
  }

  @Test
  public void shouldTrackSiblingEventsWithIdenticalFieldsSeparately() throws Exception {
    // given: two events fanned out of one input record, which share a key and record context
    final var task1 = new TestTask();
    final var task2 = new TestTask();
    final var taskId = new TaskId(0, 0);
    final var sibling1 = newEvent(task1, taskId);
    final var sibling2 = newEvent(task2, taskId);

    // when: both are in flight
    schedule("processor", 0, finalizingQueue0, sibling1, sibling2);
    assertThat(task1.startedLatch.await(10, TimeUnit.SECONDS), is(true));
    assertThat(task2.startedLatch.await(10, TimeUnit.SECONDS), is(true));

    // then: neither replaced the other in the bookkeeping, so removing the task would
    // cancel both
    assertThat(pool.getInFlight("processor", new TaskId(0, 0)).size(), is(2));

    // and: both siblings are finalized once they finish
    task1.waitLatch.countDown();
    task2.waitLatch.countDown();
    final Set<AsyncEvent> finalized = Collections.newSetFromMap(new IdentityHashMap<>());
    finalized.add(finalizingQueue0.waitForNextFinalizableEvent(1, TimeUnit.MINUTES));
    finalized.add(finalizingQueue0.waitForNextFinalizableEvent(1, TimeUnit.MINUTES));
    assertThat(finalized.size(), is(2));
  }

  @Test
  public void shouldReleaseQueuePermitWhenQueuedEventCancelledBeforeStart() throws Exception {
    // given: a single-thread pool with a budget of two queued events, where the first event
    // is running and blocked, so the second event sits in the executor queue unstarted
    final var pool1 = new AsyncThreadPool("pool1", 1, 2, mock(ResponsiveMetrics.class));
    pool1.maybeInitThreadPoolMetrics();
    final var running = new TestTask();
    try {
      schedule(pool1, "running", 0, finalizingQueue0, newEvent(running, 0));
      assertThat(running.startedLatch.await(10, TimeUnit.SECONDS), is(true));
      final var queued = new TestTask();
      schedule(pool1, "queued", 0, finalizingQueue0, newEvent(queued, 0));

      // when: the queued event is cancelled before it ever starts
      pool1.removeProcessor(AsyncProcessorId.of("queued", new TaskId(0, 0)));

      // then: both permits are available again, so a leaked permit would be visible here
      assertThat(pool1.availableQueuePermits(), is(2));
    } finally {
      running.waitLatch.countDown();
      pool1.shutdown();
    }
  }

  @Test
  public void shouldReleaseQueuePermitWhenEventCannotBeSubmitted() {
    // given: a pool whose executor no longer accepts work
    final var pool1 = new AsyncThreadPool("pool1", 1, 2, mock(ResponsiveMetrics.class));
    pool1.maybeInitThreadPoolMetrics();
    pool1.shutdown();

    // when:
    assertThrows(
        RejectedExecutionException.class,
        () -> schedule(pool1, "processor", 0, finalizingQueue0, newEvent(new TestTask(), 0))
    );

    // then: the permit acquired for the event was returned
    assertThat(pool1.availableQueuePermits(), is(2));
  }

  private static final class TestTask implements Runnable {
    private final CountDownLatch startedLatch = new CountDownLatch(1);
    private final CountDownLatch waitLatch = new CountDownLatch(1);

    @Override
    public void run() {
      startedLatch.countDown();
      try {
        waitLatch.await();
      } catch (final InterruptedException e) {
        throw new RuntimeException(e);
      }
    }
  }

  private void schedule(
      final String processor,
      final int partition,
      final FinalizingQueue finalizingQueue,
      final AsyncEvent... events
  ) {
    schedule(pool, processor, partition, finalizingQueue, events);
  }

  private void schedule(
      final AsyncThreadPool targetPool,
      final String processor,
      final int partition,
      final FinalizingQueue finalizingQueue,
      final AsyncEvent... events
  ) {
    targetPool.scheduleForProcessing(
        processor,
        new TaskId(0, partition),
        Arrays.asList(events),
        finalizingQueue,
        originalContext,
        userContext,
        mock(AsyncProcessorMetricsRecorder.class)
    );
  }

  private AsyncEvent newEvent(final TestTask task, final int partition) {
    return newEvent(task, new TaskId(0, partition));
  }

  private AsyncEvent newEvent(final TestTask task, final TaskId taskId) {
    final var event = new AsyncEvent(
        "event",
        new Record<>("k", "v", 0L),
        "async-processor",
        taskId,
        recordContext,
        0L,
        0L,
        task,
        List.of()
    );
    event.transitionToToProcess();
    return event;
  }
}
