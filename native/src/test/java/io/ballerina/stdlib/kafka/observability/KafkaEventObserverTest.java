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

import io.ballerina.runtime.observability.ObserverContext;
import io.ballerina.runtime.observability.metrics.Tag;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.testng.Assert;
import org.testng.annotations.Test;

import java.time.Duration;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

/**
 * Tests the state the {@code event_*} metrics of a Kafka client are derived from. The metrics themselves are off in
 * these tests, so only the observer's own state is checked; the Ballerina tests check the metrics.
 */
public class KafkaEventObserverTest {

    private static final TopicPartition ORDERS_0 = new TopicPartition("orders", 0);
    private static final TopicPartition ORDERS_1 = new TopicPartition("orders", 1);
    private static final TopicPartition PAYMENTS_0 = new TopicPartition("payments", 0);

    @Test
    public void testCommitSettlesRecordsBelowTheOffset() {
        KafkaEventObserver observer = observerWithRecords(3);

        observer.committed(Map.of(ORDERS_0, 2L));

        Assert.assertEquals(observer.inflight(), 1);
        observer.committed(null);
        Assert.assertEquals(observer.inflight(), 0);
    }

    @Test
    public void testServerIsTheFirstBootstrapServer() {
        assertServer("PLAINTEXT://Broker-1.Example.com:9093, broker-2:9092", "broker-1.example.com", "9093");
        assertServer("localhost", "localhost", "9092");
        assertServer("[::1]:9094", "::1", "9094");
        assertServer("[::1]", "[::1]", "9092");
        assertServer(null, "none", "none");
        assertServer("  ", "none", "none");
    }

    @Test
    public void testConsumerGroupDefaultsToNone() {
        Assert.assertEquals(new KafkaEventObserver(true, KafkaMetricsUtil.TYPE_CLIENT, null, null).getConsumerGroup(),
                KafkaMetricsUtil.NONE);
        Assert.assertEquals(new KafkaEventObserver(true, KafkaMetricsUtil.TYPE_CLIENT, null, "").getConsumerGroup(),
                KafkaMetricsUtil.NONE);
        KafkaEventObserver listener = new KafkaEventObserver(true, KafkaMetricsUtil.TYPE_LISTENER, null, "group");
        Assert.assertEquals(listener.getConsumerGroup(), "group");
        Assert.assertEquals(listener.getType(), KafkaMetricsUtil.TYPE_LISTENER);
    }

    @Test
    public void testErrorType() {
        Assert.assertEquals(KafkaEventObserver.errorType(null), KafkaMetricsUtil.NONE);
        Assert.assertEquals(KafkaEventObserver.errorType(new IllegalStateException("closed")),
                "IllegalStateException");
        // An anonymous class has no simple name
        Assert.assertEquals(KafkaEventObserver.errorType(new RuntimeException() { }), KafkaMetricsUtil.OTHER_ERROR);
    }

    @Test
    public void testPollDestinationIsTheSortedTopics() {
        Assert.assertEquals(KafkaEventObserver.pollDestination(null), KafkaMetricsUtil.NONE);
        Assert.assertEquals(KafkaEventObserver.pollDestination(List.of()), KafkaMetricsUtil.NONE);
        Assert.assertEquals(KafkaEventObserver.pollDestination(List.of("payments", "orders")), "orders,payments");
    }

    @Test
    public void testSingleTopic() {
        Assert.assertNull(KafkaEventObserver.singleTopic(ConsumerRecords.empty()));
        Assert.assertEquals(KafkaEventObserver.singleTopic(records(record(ORDERS_0, 0), record(ORDERS_1, 0))),
                "orders");
        Assert.assertNull(KafkaEventObserver.singleTopic(records(record(ORDERS_0, 0), record(PAYMENTS_0, 0))));
    }

    @Test
    public void testOnceRecordsAPollOnlyOnce() {
        KafkaEventObserver observer = new KafkaEventObserver(true, KafkaMetricsUtil.TYPE_LISTENER, null, "group");
        ConsumerRecords<?, ?> first = records(record(ORDERS_0, 0));
        ConsumerRecords<?, ?> second = records(record(ORDERS_0, 1));

        Assert.assertSame(observer.once(first), observer);
        KafkaEventObserver again = observer.once(first);
        Assert.assertNotSame(again, observer);
        again.delivered(record(ORDERS_0, 0));
        Assert.assertEquals(again.inflight(), 0, "the second binding of a poll recorded its records");
        Assert.assertSame(observer.once(second), observer);

        KafkaEventObserver disabled = new KafkaEventObserver(false, KafkaMetricsUtil.TYPE_CLIENT, null, null);
        Assert.assertSame(disabled.once(first), disabled);
        Assert.assertSame(disabled.once(first), disabled);
    }

    @Test
    public void testObserverOfAnObjectWithoutOneRecordsNothing() {
        KafkaEventObserver observer = KafkaEventObserver.of(null);
        observer.delivered(record(ORDERS_0, 0));
        Assert.assertEquals(observer.inflight(), 0);
    }

    @Test
    public void testDisabledObserverRecordsNothing() {
        KafkaEventObserver observer = new KafkaEventObserver(false, KafkaMetricsUtil.TYPE_LISTENER, "localhost:9092",
                "group");
        ConsumerRecords<?, ?> records = records(record(ORDERS_0, 0), record(ORDERS_0, 1));
        ConsumerRecord<?, ?> first = record(ORDERS_0, 0);

        observer.polled(null, records, System.nanoTime(), null);
        observer.bound(records, System.nanoTime(), null);
        observer.sendCompleted(null, null, null, 0, null);
        observer.committed(null);
        observer.handedOver(List.of(first), false, System.nanoTime(), null);
        observer.releasedFrom(records, first);
        observer.received(first);
        observer.discarded(first, KafkaMetricsUtil.OUTCOME_SKIPPED, KafkaMetricsUtil.REASON_VALIDATION_FAILED);
        observer.published("orders", 0, true, 10);
        observer.settled(List.of(first), KafkaMetricsUtil.OUTCOME_ACCEPTED, KafkaMetricsUtil.NONE);
        observer.delivered(first);
        observer.settleAll(KafkaMetricsUtil.OUTCOME_ACCEPTED, KafkaMetricsUtil.NONE);
        observer.settleBelow(Map.of(ORDERS_0, 1L), KafkaMetricsUtil.OUTCOME_ACCEPTED, KafkaMetricsUtil.NONE);
        observer.release(List.of(ORDERS_0), 0, KafkaMetricsUtil.NONE);
        observer.partitionsRevoked(List.of(ORDERS_0));
        observer.linkState(true);
        observer.linkClosed();
        observer.closed();
        ObserverContext context = new ObserverContext();
        observer.tagRuntimeContext(context, "orders");
        observer.tagRuntimeCall(null, "orders");

        Assert.assertEquals(observer.inflight(), 0);
        Assert.assertTrue(context.getAllTags().isEmpty(), "a disabled observer tagged the runtime's context");
    }

    @Test
    public void testHandedOverRecordsAreInFlightUnlessCommittedByTheConnector() {
        KafkaEventObserver observer = new KafkaEventObserver(true, KafkaMetricsUtil.TYPE_CLIENT, "localhost:9092",
                "group");
        observer.handedOver(List.of(), false, System.nanoTime(), null);
        Assert.assertEquals(observer.inflight(), 0);

        observer.handedOver(List.of(record(ORDERS_0, 0), record(ORDERS_0, 1)), false, System.nanoTime(), null);
        Assert.assertEquals(observer.inflight(), 2);

        // Committed by the connector, whether the commit worked or not, the records are not in flight
        observer.handedOver(List.of(record(ORDERS_1, 0)), true, System.nanoTime(), null);
        observer.handedOver(List.of(record(ORDERS_1, 1)), true, System.nanoTime(),
                new IllegalStateException("commit failed"));
        Assert.assertEquals(observer.inflight(), 2);

        // A record that cannot be read is not recorded
        observer.handedOver(Arrays.asList(record(ORDERS_1, 2), null), true, System.nanoTime(), null);
        Assert.assertEquals(observer.inflight(), 2);
    }

    @Test
    public void testReleaseAndRevokeTakeRecordsOutOfFlight() {
        KafkaEventObserver observer = observerWithRecords(5);
        observer.delivered(record(ORDERS_1, 0));

        observer.release(List.of(ORDERS_0, PAYMENTS_0), 3, KafkaMetricsUtil.NONE);
        Assert.assertEquals(observer.inflight(), 4);
        observer.settleBelow(Map.of(PAYMENTS_0, 3L), KafkaMetricsUtil.OUTCOME_ACCEPTED, KafkaMetricsUtil.NONE);
        Assert.assertEquals(observer.inflight(), 4);

        observer.partitionsRevoked(List.of(ORDERS_0));
        Assert.assertEquals(observer.inflight(), 1);
        observer.settleAll(KafkaMetricsUtil.OUTCOME_ACCEPTED, KafkaMetricsUtil.NONE);
        Assert.assertEquals(observer.inflight(), 0);
    }

    @Test
    public void testReleasedFromReleasesTheFailedRecordAndTheOnesAfterIt() {
        KafkaEventObserver observer = new KafkaEventObserver(true, KafkaMetricsUtil.TYPE_CLIENT, null, "group");
        ConsumerRecords<?, ?> records = records(record(ORDERS_0, 0), record(ORDERS_0, 1), record(ORDERS_0, 2),
                record(ORDERS_1, 0));

        observer.releasedFrom(records, record(ORDERS_0, 1));
        // A failed record that cannot be read is not recorded
        observer.releasedFrom(records, null);
        Assert.assertEquals(observer.inflight(), 0);
    }

    @Test
    public void testRebalanceListenerForgetsRevokedPartitions() {
        KafkaEventObserver observer = observerWithRecords(2);
        ConsumerRebalanceListener listener = observer.rebalanceListener(null);

        listener.onPartitionsAssigned(List.of(ORDERS_0));
        Assert.assertEquals(observer.inflight(), 2);
        listener.onPartitionsRevoked(List.of(ORDERS_0));
        Assert.assertEquals(observer.inflight(), 0);
        // A failure to record the rebalance does not reach Kafka
        listener.onPartitionsRevoked(null);
    }

    @Test
    public void testCloseReleasesEverythingAndStopsRecording() {
        KafkaEventObserver observer = observerWithRecords(3);
        observer.bound(records(record(ORDERS_0, 0)), System.nanoTime(), null);
        observer.linkState(true);

        observer.closed();
        Assert.assertEquals(observer.inflight(), 0);

        // Nothing changes the link of a closed client, and a late binding does not register a series again
        observer.linkState(true);
        observer.linkState(false);
        observer.linkClosed();
        observer.bound(records(record(ORDERS_0, 1)), System.nanoTime(), new IllegalStateException("late"));
        Assert.assertEquals(observer.inflight(), 0);
    }

    @Test
    public void testLinkStateTransitions() {
        KafkaEventObserver observer = new KafkaEventObserver(true, KafkaMetricsUtil.TYPE_CLIENT, null, null);
        // A client that never connected has no link to lose
        observer.linkState(false);
        observer.linkState(true);
        observer.linkState(true);
        observer.linkState(false);
        observer.linkState(false);
        observer.linkState(true);
        observer.linkClosed();
        observer.linkClosed();

        KafkaEventObserver down = new KafkaEventObserver(true, KafkaMetricsUtil.TYPE_CLIENT, null, null);
        down.linkState(true);
        down.linkState(false);
        down.linkClosed();
        Assert.assertEquals(down.inflight(), 0);
    }

    @Test
    public void testFailuresToRecordDoNotReachTheCaller() {
        KafkaEventObserver listener = new KafkaEventObserver(true, KafkaMetricsUtil.TYPE_LISTENER, null, "group");
        listener.polled(null, records(record(ORDERS_0, 0)), System.nanoTime(), null);
        listener.bound(null, System.nanoTime(), null);
        listener.sendCompleted(null, null, null, System.nanoTime(), null);
        listener.committed(new ThrowingMap());
        Assert.assertEquals(listener.inflight(), 0);
    }

    @Test
    public void testFailedPolls() {
        KafkaEventObserver listener = new KafkaEventObserver(true, KafkaMetricsUtil.TYPE_LISTENER, null, "group");
        listener.polled(null, null, System.nanoTime(), new IllegalStateException("closed"));
        KafkaEventObserver client = new KafkaEventObserver(true, KafkaMetricsUtil.TYPE_CLIENT, null, "group");
        client.linkState(true);
        client.polled(null, null, 0, new IllegalStateException("closed"));
        Assert.assertEquals(client.inflight(), 0);
    }

    @Test
    public void testPollsOfAnAssignedConsumer() {
        Properties properties = new Properties();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:1");
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(properties)) {
            consumer.assign(List.of(ORDERS_0));
            // A listener's poll destination comes from the assignment when it has no subscription
            KafkaEventObserver listener = new KafkaEventObserver(true, KafkaMetricsUtil.TYPE_LISTENER,
                    "localhost:1", "group");
            listener.polled(consumer, records(record(ORDERS_0, 0)), System.nanoTime(), null);
            listener.polled(consumer, ConsumerRecords.empty(), System.nanoTime(), null);
            KafkaEventObserver client = new KafkaEventObserver(true, KafkaMetricsUtil.TYPE_CLIENT, "localhost:1",
                    "group");
            client.polled(consumer, null, System.nanoTime(), null);
            client.polled(consumer, ConsumerRecords.empty(), System.nanoTime(), null);
            Assert.assertEquals(listener.inflight(), 0);
            consumer.close(Duration.ZERO);
        }
    }

    @Test
    public void testSendsAreRecordedWithTheirPartition() {
        KafkaEventObserver observer = new KafkaEventObserver(true, KafkaMetricsUtil.TYPE_CLIENT, null, null);
        ProducerRecord<byte[], byte[]> record = new ProducerRecord<>("orders", "order".getBytes());
        observer.sendCompleted(record, new RecordMetadata(ORDERS_1, 4, 0, 0, 0, 5), null, System.nanoTime(), null);
        observer.sendCompleted(new ProducerRecord<>("orders", 1, null, null), null, null, System.nanoTime(), null);
        observer.published("orders", null, false, 0);
        observer.published("orders", -1, false, 0);
        Assert.assertEquals(observer.inflight(), 0);
    }

    @Test
    public void testRuntimeContextIsTaggedWithTheClientIdentity() {
        KafkaEventObserver observer = new KafkaEventObserver(true, KafkaMetricsUtil.TYPE_LISTENER, null, "group");
        observer.tagRuntimeContext(null, "orders");
        observer.tagRuntimeCall(null, "orders");

        ObserverContext context = new ObserverContext();
        observer.tagRuntimeContext(context, "orders");
        Map<String, String> tags = tags(context.getAllTags());
        Assert.assertEquals(tags.get("module"), "kafka");
        Assert.assertEquals(tags.get("protocol"), "kafka");
        Assert.assertEquals(tags.get("type"), "listener");
        Assert.assertEquals(tags.get("destination.template"), "orders");
        Assert.assertEquals(tags.get("host"), KafkaMetricsUtil.getInstanceUrl());

        ObserverContext noDestination = new ObserverContext();
        observer.tagRuntimeContext(noDestination, null);
        Assert.assertEquals(tags(noDestination.getAllTags()).get("destination.template"), KafkaMetricsUtil.NONE);
        ObserverContext emptyDestination = new ObserverContext();
        observer.tagRuntimeContext(emptyDestination, "");
        Assert.assertEquals(tags(emptyDestination.getAllTags()).get("destination.template"), KafkaMetricsUtil.NONE);
    }

    private static void assertServer(String bootstrapServers, String address, String port) {
        KafkaEventObserver observer = new KafkaEventObserver(true, KafkaMetricsUtil.TYPE_CLIENT, bootstrapServers,
                null);
        Assert.assertEquals(observer.getServerAddress(), address);
        Assert.assertEquals(observer.getServerPort(), port);
    }

    private static Map<String, String> tags(Set<Tag> tags) {
        Map<String, String> values = new HashMap<>();
        tags.forEach(tag -> values.put(tag.getKey(), tag.getValue()));
        return values;
    }

    private static KafkaEventObserver observerWithRecords(int count) {
        KafkaEventObserver observer = new KafkaEventObserver(true, KafkaMetricsUtil.TYPE_CLIENT, "localhost:9092",
                "group");
        for (long offset = 0; offset < count; offset++) {
            observer.delivered(record(ORDERS_0, offset));
        }
        return observer;
    }

    private static ConsumerRecord<byte[], byte[]> record(TopicPartition partition, long offset) {
        return new ConsumerRecord<>(partition.topic(), partition.partition(), offset, null, null);
    }

    @SafeVarargs
    private static ConsumerRecords<byte[], byte[]> records(ConsumerRecord<byte[], byte[]>... records) {
        Map<TopicPartition, List<ConsumerRecord<byte[], byte[]>>> byPartition = new HashMap<>();
        for (ConsumerRecord<byte[], byte[]> record : records) {
            byPartition.computeIfAbsent(new TopicPartition(record.topic(), record.partition()),
                    partition -> new ArrayList<>()).add(record);
        }
        return new ConsumerRecords<>(byPartition);
    }

    // A commit whose offsets cannot be read
    private static final class ThrowingMap extends AbstractMap<TopicPartition, Long> {
        @Override
        public Set<Entry<TopicPartition, Long>> entrySet() {
            throw new IllegalStateException("unreadable");
        }
    }
}
