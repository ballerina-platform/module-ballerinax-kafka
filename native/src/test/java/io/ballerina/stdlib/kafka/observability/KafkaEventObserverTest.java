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

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.testng.Assert;
import org.testng.annotations.Test;

import java.util.Map;

/**
 * Tests the in-flight records an application commit settles.
 */
public class KafkaEventObserverTest {

    private static final TopicPartition ORDERS_0 = new TopicPartition("orders", 0);

    @Test
    public void testCommitSettlesRecordsBelowTheOffset() {
        KafkaEventObserver observer = observerWithRecords(3);

        observer.committed(Map.of(ORDERS_0, 2L));

        Assert.assertEquals(observer.inflight(), 1);
        observer.committed(null);
        Assert.assertEquals(observer.inflight(), 0);
    }

    private static KafkaEventObserver observerWithRecords(int count) {
        KafkaEventObserver observer = new KafkaEventObserver(true, KafkaMetricsUtil.TYPE_CLIENT, "localhost:9092",
                "group");
        for (long offset = 0; offset < count; offset++) {
            observer.delivered(new ConsumerRecord<>(ORDERS_0.topic(), ORDERS_0.partition(), offset, null, null));
        }
        return observer;
    }
}
