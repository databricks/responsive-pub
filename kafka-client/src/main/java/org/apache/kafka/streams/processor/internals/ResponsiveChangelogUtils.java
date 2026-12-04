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

package org.apache.kafka.streams.processor.internals;

import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.streams.TopologyDescription;

public final class ResponsiveChangelogUtils {
  private ResponsiveChangelogUtils() {
  }

  public static boolean isSourceChangelog(
      final InternalProcessorContext<?, ?> context,
      final TopicPartition changelog,
      final TopologyDescription topology
  ) {
    if (context instanceof AbstractProcessorContext) {
      final StateManager stateManager = ((AbstractProcessorContext<?, ?>) context).stateManager();
      if (stateManager instanceof ProcessorStateManager
          && ((ProcessorStateManager) stateManager).changelogAsSource(changelog)) {
        return true;
      }
    }

    // The topology is also checked because a task can exist before this source partition is
    // added to a shorter input topic, and so that an unrecognized context does not prevent the
    // store from initializing.
    return topology.subtopologies().stream()
        .filter(subtopology -> subtopology.id() == context.taskId().subtopology())
        .flatMap(subtopology -> subtopology.nodes().stream())
        .filter(node -> node instanceof TopologyDescription.Source)
        .map(node -> (TopologyDescription.Source) node)
        .anyMatch(source -> source.topicSet() != null
            && source.topicSet().contains(changelog.topic()));
  }
}
