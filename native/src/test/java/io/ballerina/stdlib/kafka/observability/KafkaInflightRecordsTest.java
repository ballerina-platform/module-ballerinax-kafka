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
import org.testng.Assert;
import org.testng.annotations.Test;

/**
 * Tests the in-flight records the {@code event_*} metrics count.
 */
public class KafkaInflightRecordsTest {

    private static final int LIMIT = KafkaObservabilityConstants.MAX_TRACKED_RECORDS;
    private static final TopicPartition ORDERS_0 = new TopicPartition("orders", 0);
    private static final TopicPartition ORDERS_1 = new TopicPartition("orders", 1);

    @Test
    public void testConsecutiveOffsetsShareOneRun() {
        KafkaInflightRecords records = new KafkaInflightRecords();
        for (long offset = 0; offset < 100; offset++) {
            records.add(ORDERS_0, offset);
        }
        records.add(ORDERS_0, 200);
        records.add(ORDERS_1, 0);

        Assert.assertEquals(records.size(), 102);
        Assert.assertEquals(records.size(ORDERS_0), 101);
        Assert.assertEquals(records.runs(), 3);
    }

    @Test
    public void testCommitSettlesRecordsBelowTheOffset() {
        KafkaInflightRecords records = new KafkaInflightRecords();
        for (long offset = 0; offset < 10; offset++) {
            records.add(ORDERS_0, offset);
        }
        records.add(ORDERS_0, 20);

        Assert.assertEquals(records.settleBelow(ORDERS_0, 4), 4);
        Assert.assertEquals(records.settleBelow(ORDERS_0, 15), 6);
        Assert.assertEquals(records.size(ORDERS_0), 1);
        Assert.assertEquals(records.settleBelow(ORDERS_0, 21), 1);
        Assert.assertFalse(records.contains(ORDERS_0));
        Assert.assertEquals(records.runs(), 0);
    }

    @Test
    public void testSeekReleasesRecordsAtAndAfterTheOffset() {
        KafkaInflightRecords records = new KafkaInflightRecords();
        for (long offset = 0; offset < 10; offset++) {
            records.add(ORDERS_0, offset);
        }
        records.add(ORDERS_0, 20);

        Assert.assertEquals(records.release(ORDERS_0, 6), 5);
        Assert.assertEquals(records.size(ORDERS_0), 6);
        Assert.assertEquals(records.release(ORDERS_0, 0), 6);
        Assert.assertEquals(records.size(), 0);
    }

    @Test
    public void testRunsAreCappedAndTheTotalsStayExact() {
        KafkaInflightRecords records = new KafkaInflightRecords();
        // Every record starts a new run, as on a topic with a gap after each record
        long offset = 0;
        for (int i = 0; i < LIMIT + 100; i++) {
            records.add(ORDERS_0, offset);
            offset += 2;
        }

        Assert.assertEquals(records.runs(), LIMIT);
        Assert.assertEquals(records.size(), LIMIT + 100);
        int settled = records.settleBelow(ORDERS_0, offset - 50);
        int released = records.release(ORDERS_0, 0);
        Assert.assertEquals(settled + released, LIMIT + 100);
        Assert.assertEquals(records.size(), 0);
        Assert.assertEquals(records.runs(), 0);
    }

    @Test
    public void testSeekInsideAnExtendedRunWithFewerRecordsThanItSpansRemovesTheRun() {
        KafkaInflightRecords records = new KafkaInflightRecords();
        long offset = 0;
        for (int i = 0; i < LIMIT; i++) {
            records.add(ORDERS_0, offset);
            offset += 2;
        }
        long lastRunStart = offset - 2;
        records.add(ORDERS_0, 1000 + offset);

        // The run spans more offsets above the seek than it holds records, so all of them are released with it
        Assert.assertEquals(records.release(ORDERS_0, lastRunStart + 1), 2);
        Assert.assertEquals(records.size(ORDERS_0), LIMIT - 1);
        Assert.assertEquals(records.runs(), LIMIT - 1);
    }

    @Test
    public void testUntrackedPartitionHasNothingToSettleOrRelease() {
        KafkaInflightRecords records = new KafkaInflightRecords();
        records.add(ORDERS_0, 0);

        Assert.assertEquals(records.settleBelow(ORDERS_1, 10), 0);
        Assert.assertEquals(records.release(ORDERS_1, 0), 0);
        Assert.assertEquals(records.size(), 1);
        Assert.assertFalse(records.contains(ORDERS_1));
    }

    @Test
    public void testRemoveForgetsThePartition() {
        KafkaInflightRecords records = new KafkaInflightRecords();
        records.add(ORDERS_0, 0);
        records.add(ORDERS_0, 5);
        records.add(ORDERS_1, 0);

        Assert.assertEquals(records.remove(ORDERS_0), 2);
        Assert.assertEquals(records.size(), 1);
        Assert.assertEquals(records.runs(), 1);
    }
}
