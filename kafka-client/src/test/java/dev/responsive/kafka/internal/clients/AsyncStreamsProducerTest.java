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

package dev.responsive.kafka.internal.clients;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.is;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import dev.responsive.kafka.internal.async.AsyncThreadPoolRegistry;
import dev.responsive.kafka.internal.metrics.ResponsiveMetrics;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.streams.processor.TaskId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * The async producer's flush is the commit barrier for async processors: Streams flushes the
 * producer while preparing every commit, under both ALOS and EOS, and the producer does not
 * depend on the processing guarantee. These tests build the clients in the order Streams does
 * (producer first, then consumer).
 */
@SuppressWarnings("unchecked")
class AsyncStreamsProducerTest {

  private static final String STREAM_THREAD_NAME = "app-StreamThread-1";

  private final Producer<byte[], byte[]> delegateProducer = mock(Producer.class);
  private final Consumer<byte[], byte[]> delegateConsumer = mock(Consumer.class);

  private AsyncThreadPoolRegistry registry;
  private AsyncStreamsProducer<byte[], byte[]> producer;

  @BeforeEach
  public void setup() {
    registry = new AsyncThreadPoolRegistry(1, 1, 1, mock(ResponsiveMetrics.class));
    producer = new AsyncStreamsProducer<>(
        delegateProducer,
        STREAM_THREAD_NAME + "-producer",
        registry
    );
    new AsyncStreamsConsumer<>(delegateConsumer, STREAM_THREAD_NAME + "-consumer", registry);
  }

  @AfterEach
  public void teardown() {
    registry.shutdownAsyncThreadPool(STREAM_THREAD_NAME);
  }

  @Test
  public void shouldFlushAsyncProcessorsRegisteredAfterProducerWasCreated() {
    // given: a processor registers its flush with the pool the StreamThread is using, which
    // is not the pool that existed when the producer was created
    final var flushes = new AtomicInteger();
    registry.asyncThreadPoolForStreamThread(STREAM_THREAD_NAME)
        .registerAsyncProcessor(new TaskId(0, 0), flushes::incrementAndGet);

    // when:
    producer.flush();

    // then: the flush done while preparing a commit runs the processor's pending events
    assertThat(flushes.get(), is(1));
  }

  @Test
  public void shouldFlushAsyncProcessorsOfATaskInRegistrationOrder() {
    // given: processors are registered in topological order, and a downstream processor
    // can only finish its events once the upstream processor has forwarded its own
    final List<String> flushed = new ArrayList<>();
    final var registration = registry.asyncThreadPoolForStreamThread(STREAM_THREAD_NAME);
    registration.registerAsyncProcessor(new TaskId(0, 0), () -> flushed.add("upstream"));
    registration.registerAsyncProcessor(new TaskId(0, 0), () -> flushed.add("downstream"));

    // when:
    producer.flush();

    // then:
    assertThat(flushed, contains("upstream", "downstream"));
  }

  @Test
  public void shouldFlushAsyncProcessorsBeforeFlushingTheDelegateProducer() {
    // given: flushing an async processor can forward records to the producer
    final List<String> calls = new ArrayList<>();
    registry.asyncThreadPoolForStreamThread(STREAM_THREAD_NAME)
        .registerAsyncProcessor(new TaskId(0, 0), () -> calls.add("async"));
    doAnswer(invocation -> calls.add("producer")).when(delegateProducer).flush();

    // when:
    producer.flush();

    // then: the forwarded records are in the producer's buffer when it flushes
    assertThat(calls, contains("async", "producer"));
  }

  @Test
  public void shouldNotReplaceThePoolWhenAnotherProducerIsCreatedLater() {
    // given: a processor registered with the StreamThread's pool
    final var flushes = new AtomicInteger();
    final var registration = registry.asyncThreadPoolForStreamThread(STREAM_THREAD_NAME);
    registration.registerAsyncProcessor(new TaskId(0, 0), flushes::incrementAndGet);

    // when: Streams resets the thread's producer, which creates a new one
    final var resetProducer = new AsyncStreamsProducer<>(
        mock(Producer.class),
        STREAM_THREAD_NAME + "-producer",
        registry
    );

    // then: the pool the processor is registered with stays registered and is flushed
    assertThat(registry.asyncThreadPoolForStreamThread(STREAM_THREAD_NAME) == registration,
               is(true));
    resetProducer.flush();
    assertThat(flushes.get(), is(1));
  }

  @Test
  public void shouldFlushThePoolOfTheConsumerForRealisticStreamsClientIds() {
    // given: the client ids Streams generates for a thread's producer and main consumer
    final String threadName = "my-app-2f1c8a54-9d3e-4b7a-a1c0-5e6f7a8b9c0d-StreamThread-3";
    final var otherRegistry = new AsyncThreadPoolRegistry(1, 1, 1, mock(ResponsiveMetrics.class));
    try {
      final var realisticProducer = new AsyncStreamsProducer<>(
          mock(Producer.class), threadName + "-producer", otherRegistry);
      new AsyncStreamsConsumer<>(mock(Consumer.class), threadName + "-consumer", otherRegistry);
      final var flushes = new AtomicInteger();
      otherRegistry.asyncThreadPoolForStreamThread(threadName)
          .registerAsyncProcessor(new TaskId(0, 0), flushes::incrementAndGet);

      // when:
      realisticProducer.flush();

      // then: both clients agree on which StreamThread they belong to
      assertThat(flushes.get(), is(1));
    } finally {
      otherRegistry.shutdownAsyncThreadPool(threadName);
    }
  }

  @Test
  public void shouldStillFlushTheDelegateProducerWhenNoPoolIsRegistered() {
    // given: the StreamThread's pool has already been shut down
    registry.shutdownAsyncThreadPool(STREAM_THREAD_NAME);

    // when:
    producer.flush();

    // then:
    verify(delegateProducer).flush();
  }
}
