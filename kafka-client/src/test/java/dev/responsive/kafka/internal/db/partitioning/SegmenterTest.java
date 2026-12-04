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

package dev.responsive.kafka.internal.db.partitioning;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsInRelativeOrder;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

import dev.responsive.kafka.internal.utils.TableName;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.LongStream;
import org.junit.jupiter.api.Test;

public class SegmenterTest {

  private static final TableName NAME = new TableName("table");
  private static final String CHANGELOG_TOPIC_NAME = "changelog";

  @Test
  public void shouldReturnCorrectSegmentStartTimestamp() {
    // Given:
    final var retentionPeriod = 10_000;
    final var segmentIntervalMs = 1_000;
    final var segmenter = new Segmenter(retentionPeriod, segmentIntervalMs);

    // Then:
    assertThat(segmenter.segmentStartTimestamp(0), equalTo(0L));
    assertThat(segmenter.segmentStartTimestamp(500), equalTo(0L));
    assertThat(segmenter.segmentStartTimestamp(999), equalTo(0L));
    assertThat(segmenter.segmentStartTimestamp(1_001), equalTo(1_000L));
    assertThat(segmenter.segmentStartTimestamp(2_000), equalTo(2_000L));
  }

  @Test
  public void shouldReturnCorrectActiveSegments() {
    // Given:
    final var retentionPeriod = 10_000;
    final var segmentIntervalMs = 1_000;
    final var segmenter = new Segmenter(retentionPeriod, segmentIntervalMs);

    // When:
    final var activeSegments1 = segmenter.activeSegments(1, 1_999);
    final var activeSegments2 = segmenter.activeSegments(1, 3_000);
    final var activeSegments3 = segmenter.activeSegments(1, 13_000);

    // Then:
    assertThat(activeSegments1, hasSize(2));
    assertThat(activeSegments1, containsInRelativeOrder(
        new Segmenter.SegmentPartition(1, 0),
        new Segmenter.SegmentPartition(1, 1_000)
    ));

    assertThat(activeSegments2, hasSize(4));
    assertThat(activeSegments2, containsInRelativeOrder(
        new Segmenter.SegmentPartition(1, 0),
        new Segmenter.SegmentPartition(1, 1_000),
        new Segmenter.SegmentPartition(1, 2_000),
        new Segmenter.SegmentPartition(1, 3_000)
    ));

    assertThat(activeSegments3, hasSize(11));
    assertThat(activeSegments3, containsInRelativeOrder(
        new Segmenter.SegmentPartition(1, 3_000),
        new Segmenter.SegmentPartition(1, 4_000),
        new Segmenter.SegmentPartition(1, 5_000),
        new Segmenter.SegmentPartition(1, 6_000),
        new Segmenter.SegmentPartition(1, 7_000),
        new Segmenter.SegmentPartition(1, 8_000),
        new Segmenter.SegmentPartition(1, 9_000),
        new Segmenter.SegmentPartition(1, 10_000),
        new Segmenter.SegmentPartition(1, 11_000),
        new Segmenter.SegmentPartition(1, 12_000),
        new Segmenter.SegmentPartition(1, 13_000)
    ));
  }

  @Test
  public void shouldReturnCorrectRolledSegments() {
    // Given:
    final var retentionPeriod = 10_000;
    final var segmentIntervalMs = 1_000;
    final var segmenter = new Segmenter(retentionPeriod, segmentIntervalMs);
    final var tableName = "test1";
    final var kafkaPartition = 1;

    // When:
    final var rolledSegments1 = segmenter.rolledSegments(tableName, kafkaPartition,
        0, 1_000
    );
    final var rolledSegments2 = segmenter.rolledSegments(tableName, kafkaPartition,
        0, 2_000
    );
    final var rolledSegments3 = segmenter.rolledSegments(tableName, kafkaPartition,
        2_000, 4_000
    );
    final var rolledSegments4 = segmenter.rolledSegments(tableName, kafkaPartition,
        0, 500
    );
    final var rolledSegments5 = segmenter.rolledSegments(tableName, kafkaPartition,
        9_500, 12_500
    );

    // Then:
    assertThat(rolledSegments1, equalTo(new Segmenter.SegmentRoll(
        LongStream.empty(), LongStream.of(1_000)
    )));
    assertThat(rolledSegments2, equalTo(new Segmenter.SegmentRoll(
        LongStream.empty(), LongStream.of(1_000, 2_000)
    )));
    assertThat(rolledSegments3, equalTo(new Segmenter.SegmentRoll(
        LongStream.of(), LongStream.of(3_000, 4_000)
    )));
    assertThat(rolledSegments4, equalTo(new Segmenter.SegmentRoll(
        LongStream.of(), LongStream.of()
    )));
    assertThat(rolledSegments5, equalTo(new Segmenter.SegmentRoll(
        LongStream.of(0, 1_000), LongStream.of(10_000, 11_000, 12_000)
    )));
  }

  @Test
  public void shouldBoundRolledSegmentsForLargeStreamTimeJump() {
    // Given:
    final var retentionPeriod = 10_000;
    final var segmentIntervalMs = 1_000;
    final var segmenter = new Segmenter(retentionPeriod, segmentIntervalMs);
    final var tableName = "test1";
    final var kafkaPartition = 1;

    // When: a single record jumps stream-time by ~1e6 segments
    final var rolled = segmenter.rolledSegments(tableName, kafkaPartition,
        5_000, 1_000_000_000
    );

    // Then: only the live segments are expired and only the retained segments are created
    assertThat(rolled, equalTo(new Segmenter.SegmentRoll(
        LongStream.rangeClosed(0, 5).map(id -> id * segmentIntervalMs),
        LongStream.rangeClosed(999_990, 1_000_000).map(id -> id * segmentIntervalMs)
    )));
  }

  @Test
  public void shouldRollSegmentsWrittenWithinBatchThatExpireBeforeBatchEnd() {
    // Given:
    final var retentionPeriod = 10_000;
    final var segmentIntervalMs = 1_000;
    final var segmenter = new Segmenter(retentionPeriod, segmentIntervalMs);
    final var tableName = "test1";
    final var kafkaPartition = 1;

    // When: a record at 3_500 is written, then stream-time advances to 30_000 in the same batch
    final var rolled = segmenter.rolledSegments(tableName, kafkaPartition,
        0, 30_000, List.of(3_500L)
    );

    // Then: segment 3 is created and expired within the batch, like any other transient segment
    assertThat(rolled, equalTo(new Segmenter.SegmentRoll(
        LongStream.of(0, 3_000),
        LongStream.concat(LongStream.of(3_000), LongStream.rangeClosed(20, 30)
            .map(id -> id * segmentIntervalMs))
    )));
  }

  @Test
  public void shouldNeverLiveOrRecreateSegmentsOnceExpired() {
    // Given: stream-time only moves forward, as it does in the persisted metadata
    final var segmenter = new Segmenter(10_000, 1_000);
    final long[] streamTimes = {0, 5_000, 12_000, 30_000, 1_000_000};
    final Set<Long> expired = new HashSet<>();

    for (int i = 1; i < streamTimes.length; i++) {
      // When: a roll expires segments
      expired.addAll(segmenter.rolledSegments("test1", 1, streamTimes[i - 1], streamTimes[i])
          .segmentsToExpire());

      // Then: no later stream-time has those segments live, and no later roll creates them
      for (int j = i; j < streamTimes.length; j++) {
        final Set<Long> live = segmenter.activeSegments(1, streamTimes[j]).stream()
            .map(partition -> partition.segmentStartTimestamp)
            .collect(Collectors.toSet());
        assertThat(live.stream().filter(expired::contains).collect(Collectors.toList()),
            empty());
      }
      for (int j = i + 1; j < streamTimes.length; j++) {
        final var created = segmenter.rolledSegments(
            "test1", 1, streamTimes[j - 1], streamTimes[j]).segmentsToCreate();
        assertThat(created.stream().filter(expired::contains).collect(Collectors.toList()),
            empty());
      }
    }
  }

  @Test
  public void shouldReturnCorrectRange() {
    // Given:
    final var retentionPeriod = 10_000;
    final var segmentIntervalMs = 1_000;
    final var segmenter = new Segmenter(retentionPeriod, segmentIntervalMs);
    final var kafkaPartition = 1;

    // When:
    final var segments1 = segmenter.range(kafkaPartition, 0, 1_000);
    final var segments2 = segmenter.range(kafkaPartition, 0, 3_000);
    final var segments3 = segmenter.range(kafkaPartition, 1_000, 4_000);
    final var reverseSegments1 = segmenter.reverseRange(kafkaPartition, 0, 1_000);
    final var reverseSegments2 = segmenter.reverseRange(kafkaPartition, 0, 3_000);
    final var reverseSegments3 = segmenter.reverseRange(kafkaPartition, 1_000, 4_000);

    // Then:
    assertThat(segments1, hasSize(2));
    assertThat(segments1, containsInRelativeOrder(
        new Segmenter.SegmentPartition(1, 0),
        new Segmenter.SegmentPartition(1, 1_000)
    ));

    assertThat(segments2, hasSize(4));
    assertThat(segments2, containsInRelativeOrder(
        new Segmenter.SegmentPartition(1, 0),
        new Segmenter.SegmentPartition(1, 1_000),
        new Segmenter.SegmentPartition(1, 2_000),
        new Segmenter.SegmentPartition(1, 3_000)
    ));

    assertThat(segments3, hasSize(4));
    assertThat(segments3, containsInRelativeOrder(
        new Segmenter.SegmentPartition(1, 1_000),
        new Segmenter.SegmentPartition(1, 2_000),
        new Segmenter.SegmentPartition(1, 3_000),
        new Segmenter.SegmentPartition(1, 4_000)
    ));

    // *** REVERSE SEGMENTS ***
    Collections.reverse(segments1);
    Collections.reverse(segments2);
    Collections.reverse(segments3);
    assertThat(reverseSegments1, equalTo(segments1));
    assertThat(reverseSegments2, equalTo(segments2));
    assertThat(reverseSegments3, equalTo(segments3));
  }

}
