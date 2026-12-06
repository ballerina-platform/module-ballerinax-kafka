/*
 * Copyright (c) 2026, WSO2 LLC. (https://www.wso2.com).
 *
 * WSO2 LLC. licenses this file to you under the Apache License,
 * Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package io.ballerina.stdlib.kafka.observability;

import org.apache.kafka.common.TopicPartition;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * The records handed to the application and not yet committed, per partition. Callers synchronize.
 * <p>
 * The offsets are kept as runs of consecutive offsets, so the memory grows with the gaps between them, not with the
 * number of records. At most {@link KafkaObservabilityConstants#MAX_TRACKED_RECORDS} runs are kept. Past that, a
 * record extends the last run of its partition over the gap. Such a run holds fewer records than it spans, so a
 * commit or seek inside it can only estimate how many of them it covers. Every record is still settled or released
 * exactly once, so the totals stay exact.
 */
final class KafkaInflightRecords {

    private final Map<TopicPartition, Partition> partitions = new HashMap<>();
    private int runs;
    private int size;

    /**
     * Tracks one record.
     */
    void add(TopicPartition partition, long offset) {
        Partition tracked = partitions.computeIfAbsent(partition, p -> new Partition());
        Run last = tracked.runs.peekLast();
        if (last != null && (offset == last.to + 1 || runs >= KafkaObservabilityConstants.MAX_TRACKED_RECORDS)) {
            last.to = Math.max(last.to, offset);
            last.count++;
        } else {
            tracked.runs.addLast(new Run(offset));
            runs++;
        }
        tracked.count++;
        size++;
    }

    /**
     * Removes the records below {@code offset} and returns how many there were.
     */
    int settleBelow(TopicPartition partition, long offset) {
        Partition tracked = partitions.get(partition);
        if (tracked == null) {
            return 0;
        }
        int settled = 0;
        while (!tracked.runs.isEmpty() && tracked.runs.peekFirst().from < offset) {
            Run first = tracked.runs.peekFirst();
            if (first.to < offset) {
                settled += first.count;
                removeFirst(tracked);
                continue;
            }
            int below = (int) Math.min(first.count, offset - first.from);
            settled += below;
            first.count -= below;
            first.from = offset;
            if (first.count == 0) {
                removeFirst(tracked);
            }
            break;
        }
        return removed(partition, tracked, settled);
    }

    /**
     * Removes the records at or after {@code offset} and returns how many there were.
     */
    int release(TopicPartition partition, long offset) {
        Partition tracked = partitions.get(partition);
        if (tracked == null) {
            return 0;
        }
        int released = 0;
        while (!tracked.runs.isEmpty() && tracked.runs.peekLast().to >= offset) {
            Run last = tracked.runs.peekLast();
            if (last.from >= offset) {
                released += last.count;
                removeLast(tracked);
                continue;
            }
            int above = (int) Math.min(last.count, last.to - offset + 1);
            released += above;
            last.count -= above;
            last.to = offset - 1;
            if (last.count == 0) {
                removeLast(tracked);
            }
            break;
        }
        return removed(partition, tracked, released);
    }

    /**
     * Forgets a partition and returns how many records it had.
     */
    int remove(TopicPartition partition) {
        Partition tracked = partitions.remove(partition);
        if (tracked == null) {
            return 0;
        }
        runs -= tracked.runs.size();
        size -= tracked.count;
        return tracked.count;
    }

    boolean contains(TopicPartition partition) {
        return partitions.containsKey(partition);
    }

    List<TopicPartition> partitions() {
        return new ArrayList<>(partitions.keySet());
    }

    int size(TopicPartition partition) {
        Partition tracked = partitions.get(partition);
        return tracked == null ? 0 : tracked.count;
    }

    int size() {
        return size;
    }

    int runs() {
        return runs;
    }

    private void removeFirst(Partition tracked) {
        tracked.runs.pollFirst();
        runs--;
    }

    private void removeLast(Partition tracked) {
        tracked.runs.pollLast();
        runs--;
    }

    private int removed(TopicPartition partition, Partition tracked, int count) {
        tracked.count -= count;
        size -= count;
        if (tracked.runs.isEmpty()) {
            partitions.remove(partition);
        }
        return count;
    }

    private static final class Partition {
        private final ArrayDeque<Run> runs = new ArrayDeque<>();
        private int count;
    }

    private static final class Run {
        private long from;
        private long to;
        private int count;

        private Run(long offset) {
            this.from = offset;
            this.to = offset;
            this.count = 1;
        }
    }
}
