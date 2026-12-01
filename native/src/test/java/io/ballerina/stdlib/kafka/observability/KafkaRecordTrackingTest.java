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

import java.util.List;
import java.util.Map;

/**
 * Tests the tracking of uncommitted records that commit links come from.
 */
public class KafkaRecordTrackingTest {

    private static final int LIMIT = KafkaObservabilityConstants.MAX_TRACKED_RECORDS;
    private static final TopicPartition ORDERS_0 = new TopicPartition("orders", 0);
    private static final TopicPartition ORDERS_1 = new TopicPartition("orders", 1);
    private static final String HANDLER_SPAN = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
    private static final String POLL_SPAN = "00-0af7651916cd43dd8448eb211c80319c-00f067aa0ba902b7-01";

    @Test
    public void testCommitOffsetSettlesRecordsBelowTheOffset() {
        KafkaTracingUtil.Records records = new KafkaTracingUtil.Records();
        for (long offset = 0; offset < 5; offset++) {
            records.track(ORDERS_0, offset, received(HANDLER_SPAN));
            records.track(ORDERS_1, offset, received(HANDLER_SPAN));
        }

        KafkaTracingUtil.Settlement settlement = records.settle(Map.of(ORDERS_0, 3L));

        Assert.assertEquals(settlement.size(), 3);
        Assert.assertTrue(settlement.complete());
        Assert.assertEquals(records.size(), 7);
    }

    @Test
    public void testCommitLinksOnceToEachReceivingSpan() {
        KafkaTracingUtil.Records records = new KafkaTracingUtil.Records();
        records.track(ORDERS_0, 0, received(HANDLER_SPAN));
        records.track(ORDERS_0, 1, received(HANDLER_SPAN));
        records.track(ORDERS_1, 0, received(POLL_SPAN));

        KafkaTracingUtil.Settlement settlement = records.settle(null);
        List<KafkaSpanLink> links = settlement.receiveLinks();

        Assert.assertEquals(settlement.size(), 3);
        Assert.assertEquals(links.size(), 2);
        Assert.assertTrue(links.get(0).pointsTo(Map.of("traceparent", HANDLER_SPAN)));
        Assert.assertTrue(links.get(1).pointsTo(Map.of("traceparent", POLL_SPAN)));
        Assert.assertEquals(records.size(), 0);
    }

    @Test
    public void testCommitCoveringADroppedRecordIsIncomplete() {
        KafkaTracingUtil.Records records = new KafkaTracingUtil.Records();
        for (long offset = 0; offset <= LIMIT; offset++) {
            records.track(ORDERS_0, offset, received(HANDLER_SPAN));
        }

        Assert.assertEquals(records.size(), LIMIT);
        Assert.assertFalse(records.settle(Map.of(ORDERS_0, 1L)).complete());
        Assert.assertTrue(records.settle(Map.of(ORDERS_0, 2L)).complete());
    }

    @Test
    public void testEachCommitCoveringPartOfTheDroppedRecordsIsIncomplete() {
        KafkaTracingUtil.Records records = new KafkaTracingUtil.Records();
        for (long offset = 0; offset <= LIMIT + 1; offset++) {
            records.track(ORDERS_0, offset, received(HANDLER_SPAN));
        }

        Assert.assertFalse(records.settle(Map.of(ORDERS_0, 1L)).complete());
        Assert.assertFalse(records.settle(Map.of(ORDERS_0, 2L)).complete());
        Assert.assertTrue(records.settle(Map.of(ORDERS_0, 3L)).complete());
    }

    @Test
    public void testCommitBelowTheDroppedRecordsIsComplete() {
        KafkaTracingUtil.Records records = new KafkaTracingUtil.Records();
        for (long offset = 5; offset <= LIMIT + 6; offset++) {
            records.track(ORDERS_0, offset, received(HANDLER_SPAN));
        }

        Assert.assertTrue(records.settle(Map.of(ORDERS_0, 5L)).complete());
        Assert.assertFalse(records.settle(Map.of(ORDERS_0, 6L)).complete());
        Assert.assertFalse(records.settle(Map.of(ORDERS_0, 7L)).complete());
        Assert.assertTrue(records.settle(Map.of(ORDERS_0, 8L)).complete());
    }

    @Test
    public void testSeekReleasesRecordsAtAndAfterTheOffset() {
        KafkaTracingUtil.Records records = new KafkaTracingUtil.Records();
        for (long offset = 0; offset < 5; offset++) {
            records.track(ORDERS_0, offset, received(HANDLER_SPAN));
        }

        records.release(List.of(ORDERS_0), 2);

        Assert.assertEquals(records.size(), 2);
        Assert.assertEquals(records.settle(null).size(), 2);
    }

    @Test
    public void testSeekToADroppedRecordForgetsTheDroppedRecordsFromThere() {
        KafkaTracingUtil.Records records = new KafkaTracingUtil.Records();
        // Offsets 5 and 6 are dropped at the limit.
        for (long offset = 5; offset <= LIMIT + 6; offset++) {
            records.track(ORDERS_0, offset, received(HANDLER_SPAN));
        }

        records.release(List.of(ORDERS_0), 5);

        Assert.assertTrue(records.settle(Map.of(ORDERS_0, 7L)).complete());
    }

    @Test
    public void testSeekAfterTheDroppedRecordsKeepsThem() {
        KafkaTracingUtil.Records records = new KafkaTracingUtil.Records();
        // Offsets 5 and 6 are dropped at the limit.
        for (long offset = 5; offset <= LIMIT + 6; offset++) {
            records.track(ORDERS_0, offset, received(HANDLER_SPAN));
        }

        records.release(List.of(ORDERS_0), 7);

        Assert.assertFalse(records.settle(Map.of(ORDERS_0, 7L)).complete());
    }

    @Test
    public void testSeekBetweenTheDroppedRecordsKeepsTheOnesBelow() {
        KafkaTracingUtil.Records records = new KafkaTracingUtil.Records();
        // Offsets 5 and 6 are dropped at the limit.
        for (long offset = 5; offset <= LIMIT + 6; offset++) {
            records.track(ORDERS_0, offset, received(HANDLER_SPAN));
        }

        records.release(List.of(ORDERS_0), 6);

        Assert.assertFalse(records.settle(Map.of(ORDERS_0, 6L)).complete());
        Assert.assertTrue(records.settle(Map.of(ORDERS_0, 7L)).complete());
    }

    private static KafkaTracingUtil.Received received(String traceParent) {
        return new KafkaTracingUtil.Received(Map.of("traceparent", traceParent), "orders");
    }
}
