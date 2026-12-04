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

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.File;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.utils.LogContext;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.TopologyDescription;
import org.apache.kafka.streams.processor.TaskId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ResponsiveChangelogUtilsTest {
  @TempDir
  File taskDirectory;

  @Test
  public void shouldUseTaskSourcePartitionsRatherThanTopicNames() {
    final var source = new TopicPartition("orders-changelog", 1);
    final var changelog = new TopicPartition("orders", 1);
    final Set<TopicPartition> sourcePartitions = new HashSet<>(Set.of(source));
    final var topology = new Topology()
        .addSource("source", source.topic())
        .addSource("other-source", changelog.topic())
        .describe();
    final int subtopologyId = topology.subtopologies().stream()
        .filter(subtopology -> subtopology.nodes().stream()
            .filter(node -> node instanceof TopologyDescription.Source)
            .map(node -> (TopologyDescription.Source) node)
            .anyMatch(node -> node.topicSet().contains(source.topic())))
        .findFirst().orElseThrow().id();
    final var taskId = new TaskId(subtopologyId, 1);
    final var stateDirectory = mock(StateDirectory.class);
    when(stateDirectory.getOrCreateDirectoryForTask(taskId)).thenReturn(taskDirectory);
    when(stateDirectory.checkpointFileFor(taskId))
        .thenReturn(new File(taskDirectory, "checkpoint"));
    final var stateManager = new ProcessorStateManager(
        taskId,
        Task.TaskType.ACTIVE,
        true,
        new LogContext(),
        stateDirectory,
        mock(ChangelogRegister.class),
        Map.of(),
        sourcePartitions,
        false);
    final var context = mock(ProcessorContextImpl.class);
    when(context.stateManager()).thenReturn(stateManager);
    when(context.taskId()).thenReturn(taskId);

    assertTrue(ResponsiveChangelogUtils.isSourceChangelog(context, source, topology));
    assertFalse(ResponsiveChangelogUtils.isSourceChangelog(context, changelog, topology));
    assertTrue(ResponsiveChangelogUtils.isSourceChangelog(
        context, new TopicPartition("orders-changelog", 2), topology));
    sourcePartitions.clear();
    assertTrue(ResponsiveChangelogUtils.isSourceChangelog(context, source, topology));
  }

  @Test
  public void shouldUseTopologyForUnsupportedProcessorContext() {
    final var context = mock(InternalProcessorContext.class);
    when(context.taskId()).thenReturn(new TaskId(0, 0));
    final var source = mock(TopologyDescription.Source.class);
    when(source.topicSet()).thenReturn(Set.of("orders"));
    final var subtopology = mock(TopologyDescription.Subtopology.class);
    when(subtopology.id()).thenReturn(0);
    when(subtopology.nodes()).thenReturn(Set.of(source));
    final var topology = mock(TopologyDescription.class);
    when(topology.subtopologies()).thenReturn(Set.of(subtopology));

    assertTrue(ResponsiveChangelogUtils.isSourceChangelog(
        context, new TopicPartition("orders", 0), topology));
    assertFalse(ResponsiveChangelogUtils.isSourceChangelog(
        context, new TopicPartition("app-store-changelog", 0), topology));
  }
}
