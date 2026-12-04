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

import static dev.responsive.kafka.internal.utils.Utils.extractThreadNameFromProducerClientId;

import dev.responsive.kafka.internal.async.AsyncThreadPoolRegistration;
import dev.responsive.kafka.internal.async.AsyncThreadPoolRegistry;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.common.errors.ProducerFencedException;

/**
 * Simple wrapper around the underlying ResponsiveProducer that makes sure any pending async
 * records get flushed through the topology before the records they produced are committed.
 * <p>
 * Streams flushes the producer while preparing every commit, under both ALOS and EOS, so this
 * is the commit barrier for async processors that have no connected state store to hook a
 * cache flush into.
 * <p>
 * The producer does not own the StreamThread's async pool, which belongs to the
 * {@link AsyncStreamsConsumer}. Streams creates the producer before the consumer and also
 * creates a new producer when it resets one, so starting a pool here would replace the pool
 * that processors are registered with. The flush instead looks up the registration for the
 * StreamThread at flush time.
 */
public class AsyncStreamsProducer<K, V> extends DelegatingProducer<K, V> {

  private final String streamThreadName;
  private final AsyncThreadPoolRegistry asyncThreadPoolRegistry;

  public AsyncStreamsProducer(
      final Producer<K, V> delegate,
      final String clientId,
      final AsyncThreadPoolRegistry asyncThreadPoolRegistry
  ) {
    super(delegate);
    this.streamThreadName = extractThreadNameFromProducerClientId(clientId);

    this.asyncThreadPoolRegistry = asyncThreadPoolRegistry;
  }

  @Override
  public void commitTransaction() throws ProducerFencedException {
    // TODO: we should check for unflushed records here and throw an exception
    //  once EOSv1 is officially deprecated, before that it's possible that some
    //  tasks are not part of this commit and in theory could still be processing
    super.commitTransaction();
  }
  
  @Override
  public void flush() {
    // Resolve the pool at flush time, since it is only registered once the consumer exists
    final AsyncThreadPoolRegistration asyncThreadPoolRegistration =
        asyncThreadPoolRegistry.asyncThreadPoolForStreamThread(streamThreadName);
    if (asyncThreadPoolRegistration != null) {
      asyncThreadPoolRegistration.flushAllAsyncEvents();
    }
    super.flush();
  }
}
