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

import io.ballerina.runtime.observability.ObservabilityConstants;
import io.ballerina.runtime.observability.ObserverContext;
import io.ballerina.runtime.observability.metrics.Tag;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.testng.Assert;
import org.testng.annotations.Test;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * Tests the tracing helpers that do not need a span, and what the tracing calls do when tracing is off, as it is in
 * these tests. The Ballerina tests check the spans.
 */
public class KafkaTracingUtilTest {

    private static final TopicPartition ORDERS_0 = new TopicPartition("orders", 0);
    private static final String TRACEPARENT = "traceparent";
    private static final String SEND_SPAN = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
    private static final String POLL_SPAN = "00-0af7651916cd43dd8448eb211c80319c-00f067aa0ba902b7-01";

    @Test
    public void testTraceHeadersOfARecord() {
        Assert.assertTrue(KafkaTracingUtil.traceHeadersOf(null).isEmpty());
        Headers headers = new RecordHeaders();
        headers.add("tracestate", "vendor=1".getBytes(StandardCharsets.UTF_8));
        Assert.assertTrue(KafkaTracingUtil.traceHeadersOf(headers).isEmpty(), "trace headers without a traceparent");

        headers.add(TRACEPARENT, SEND_SPAN.getBytes(StandardCharsets.UTF_8));
        headers.add("baggage", null);
        headers.add("content-type", "text/plain".getBytes(StandardCharsets.UTF_8));
        Map<String, String> traceHeaders = KafkaTracingUtil.traceHeadersOf(headers);
        Assert.assertEquals(traceHeaders, Map.of(TRACEPARENT, SEND_SPAN, "tracestate", "vendor=1"));
    }

    @Test
    public void testEventSpanTags() {
        KafkaEventObserver observer = new KafkaEventObserver(true, KafkaMetricsUtil.TYPE_LISTENER, "broker:9093",
                "group");
        Map<String, String> tags = KafkaTracingUtil.eventSpanTags(observer, "orders");
        Assert.assertEquals(tags, Map.of(
                "module", "kafka",
                "protocol", "kafka",
                "type", "listener",
                "destination.template", "orders",
                "destination.name", "orders",
                "destination.kind", "topic",
                "server.address", "broker",
                "server.port", "9093"));
    }

    @Test
    public void testOperationNameWithoutTheModule() {
        Assert.assertEquals(KafkaTracingUtil.operationName("Transaction", "commit"),
                "ballerinax/kafka/Transaction:commit");
    }

    @Test
    public void testTracingCallsDoNothingWithoutASpan() {
        KafkaEventObserver observer = new KafkaEventObserver(true, KafkaMetricsUtil.TYPE_CLIENT, null, "group");
        ConsumerRecords<byte[], byte[]> records = new ConsumerRecords<>(Map.of(ORDERS_0,
                List.of(new ConsumerRecord<>("orders", 0, 0, null, null))));
        ProducerRecord<byte[], byte[]> record = new ProducerRecord<>("orders", "order".getBytes());

        KafkaTracingUtil.traceResourceInvocation(null, null);
        KafkaTracingUtil.traceResourceInvocation(null, null, "orders");
        Assert.assertNull(KafkaTracingUtil.injectTraceContext(null, record, observer));
        Assert.assertNull(record.headers().lastHeader(TRACEPARENT));
        KafkaTracingUtil.tagSendSpan(null, null);
        KafkaTracingUtil.tagSendSpan(new ObserverContext(), null);
        Assert.assertTrue(KafkaTracingUtil.sendLinks(null, "orders").isEmpty());
        Assert.assertTrue(KafkaTracingUtil.sendLinks(new ObserverContext(), "orders").isEmpty());
        KafkaTracingUtil.traceClientReceive(new ObserverContext(), null, records, observer, false);
        KafkaTracingUtil.traceListenerReceive(null, records, observer, null);
        KafkaTracingUtil.traceCommit(null, null, observer, null);
        Assert.assertNull(KafkaTracingUtil.createStrandProperties(null, records, observer));
        KafkaTracingUtil.releaseRecords(null, List.of(ORDERS_0), 0);
        KafkaTracingUtil.forgetConsumer(null);
        KafkaTracingUtil.finishSpan(null, true);
    }

    @Test
    public void testCommitLinksCountTheRecordsOfEachReceivingSpan() {
        KafkaTracingUtil.Settlement settlement = new KafkaTracingUtil.Settlement(List.of(
                new KafkaTracingUtil.Received(Map.of(TRACEPARENT, POLL_SPAN), "orders"),
                new KafkaTracingUtil.Received(Map.of(TRACEPARENT, POLL_SPAN), "payments"),
                new KafkaTracingUtil.Received(Map.of(TRACEPARENT, SEND_SPAN), "orders"),
                // A record received without a span has nothing to link to
                new KafkaTracingUtil.Received(Map.of(), "orders")), true);

        Assert.assertEquals(settlement.size(), 4);
        List<KafkaSpanLink> links = settlement.receiveLinks();
        Assert.assertEquals(links.size(), 2);
        Assert.assertEquals(links.get(0).traceContext(), Map.of(TRACEPARENT, POLL_SPAN));
        Assert.assertEquals(links.get(1).traceContext(), Map.of(TRACEPARENT, SEND_SPAN));
    }

    @Test
    public void testCommitOfEverythingCoversDroppedRecords() {
        KafkaTracingUtil.Records records = new KafkaTracingUtil.Records();
        for (long offset = 0; offset <= KafkaObservabilityConstants.MAX_TRACKED_RECORDS; offset++) {
            records.track(ORDERS_0, offset, new KafkaTracingUtil.Received(Map.of(TRACEPARENT, POLL_SPAN), "orders"));
        }
        // The only record left of the partition is released, so only the dropped record is left to commit
        records.release(List.of(ORDERS_0), 1);
        Assert.assertEquals(records.size(), 0);

        KafkaTracingUtil.Settlement settlement = records.settle(null);
        Assert.assertFalse(settlement.complete());
        Assert.assertEquals(settlement.size(), 0);
        Assert.assertTrue(records.settle(null).complete());
    }

    @Test
    public void testSpanLinkTarget() {
        KafkaSpanLink link = new KafkaSpanLink(Map.of(TRACEPARENT, SEND_SPAN), Map.of("destination.name", "orders"));
        Assert.assertEquals(link.spanId(), "0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331");
        Assert.assertTrue(link.pointsTo(Map.of(TRACEPARENT, SEND_SPAN)));
        Assert.assertFalse(link.pointsTo(Map.of(TRACEPARENT, POLL_SPAN)));
        Assert.assertFalse(link.pointsTo(Map.of()));

        KafkaSpanLink noTarget = new KafkaSpanLink(Map.of(), Map.of());
        Assert.assertNull(noTarget.spanId());
        Assert.assertFalse(noTarget.pointsTo(Map.of()));
        Assert.assertNull(new KafkaSpanLink(Map.of(TRACEPARENT, "malformed"), Map.of()).spanId());
    }

    @Test
    public void testTransactionTraceWithoutTracing() {
        int[] observed = {0};
        Supplier<KafkaEventObserver> observer = () -> {
            observed[0]++;
            return new KafkaEventObserver(true, KafkaMetricsUtil.TYPE_CLIENT, null, null);
        };
        KafkaTransactionTrace trace = new KafkaTransactionTrace(observer);
        trace.record(new ObserverContext(), "orders", List.of(new KafkaSpanLink(Map.of(TRACEPARENT, SEND_SPAN),
                Map.of())));
        trace.record(new ObserverContext(), "orders", List.of());
        trace.finish(true, false);
        trace.finish(false, true);
        Assert.assertEquals(observed[0], 0, "a transaction without traced sends was traced");
    }

    @Test
    public void testHandlerOfOneRecordContinuesTheTraceOfItsSend() {
        KafkaEventObserver observer = new KafkaEventObserver(true, KafkaMetricsUtil.TYPE_LISTENER, null, "group");
        Headers headers = new RecordHeaders();
        headers.add(TRACEPARENT, SEND_SPAN.getBytes(StandardCharsets.UTF_8));
        ConsumerRecord<byte[], byte[]> traced = new ConsumerRecord<>("orders", 0, 0, 0, TimestampType.CREATE_TIME, 0,
                0, null, null, headers, Optional.empty());

        KafkaRecordsObserverContext context = new KafkaRecordsObserverContext("client", "localhost:9092",
                new ConsumerRecords<>(Map.of(ORDERS_0, List.of(traced))), observer, null);
        Assert.assertEquals(context.getProperty(ObservabilityConstants.PROPERTY_TRACE_PROPERTIES),
                Map.of(TRACEPARENT, SEND_SPAN));
        context.setSpan(null);
        Assert.assertNull(context.getSpan());

        // Several records cannot all be parents, and a record without trace headers has none
        ConsumerRecord<byte[], byte[]> untraced = new ConsumerRecord<>("orders", 0, 1, null, null);
        Assert.assertNull(new KafkaRecordsObserverContext("client", "localhost:9092",
                new ConsumerRecords<>(Map.of(ORDERS_0, List.of(traced, untraced))), observer, null)
                .getProperty(ObservabilityConstants.PROPERTY_TRACE_PROPERTIES));
        KafkaRecordsObserverContext noParent = new KafkaRecordsObserverContext("client", "localhost:9092",
                new ConsumerRecords<>(Map.of(ORDERS_0, List.of(untraced))), null, null);
        Assert.assertNull(noParent.getProperty(ObservabilityConstants.PROPERTY_TRACE_PROPERTIES));
        noParent.setSpan(null);
    }

    @Test
    public void testEventObserverContextTags() {
        Map<String, String> tags = tags(new KafkaEventObserverContext("client", null, null, null));
        Assert.assertEquals(tags.get("server.address"), KafkaMetricsUtil.NONE);
        Assert.assertEquals(tags.get("server.port"), KafkaMetricsUtil.NONE);
        Assert.assertEquals(tags.get("destination.template"), KafkaMetricsUtil.NONE);
        Assert.assertEquals(tags.get("destination.kind"), "topic");
        Assert.assertEquals(tags(new KafkaEventObserverContext("client", "broker", "9092", "")).get(
                "destination.template"), KafkaMetricsUtil.NONE);
        Assert.assertEquals(tags(new KafkaEventObserverContext("client", "broker", "9092", "orders")).get(
                "destination.template"), "orders");
    }

    @Test
    public void testEventMetricsAreNotReportedWhenMetricsAreOff() {
        KafkaEventObserverContext context = new KafkaEventObserverContext("client", "broker", "9092", "orders");
        KafkaMetricsUtil.reportEventStage(context, KafkaMetricsUtil.STAGE_RECEIVED, KafkaMetricsUtil.OUTCOME_SUCCESS,
                null, null, 1);
        KafkaMetricsUtil.reportBytesTransferred(context, KafkaMetricsUtil.DIRECTION_INBOUND, 10);
        KafkaMetricsUtil.reportDatabindingDuration(context, KafkaMetricsUtil.HANDLER_ON_CONSUMER_RECORD,
                KafkaMetricsUtil.NONE, 0.1);
        KafkaMetricsUtil.reportInternalOperationDuration(context, KafkaMetricsUtil.OPERATION_POLL,
                KafkaMetricsUtil.NONE, 0.1);
        KafkaMetricsUtil.reportLinksActive(context, 1);
        KafkaMetricsUtil.reportInProgress(context, KafkaMetricsUtil.INPROGRESS_INFLIGHT, 1);
        KafkaMetricsUtil.removeInProgress(context, KafkaMetricsUtil.INPROGRESS_INFLIGHT);
        // None of them added the tags of a metric to the context
        Assert.assertFalse(tags(context).containsKey("event.stage"));
        Assert.assertFalse(tags(context).containsKey("direction"));
        Assert.assertFalse(tags(context).containsKey("link.kind"));
        Assert.assertFalse(tags(context).containsKey("inprogress.kind"));
    }

    private static Map<String, String> tags(ObserverContext context) {
        Map<String, String> values = new HashMap<>();
        for (Tag tag : context.getAllTags()) {
            values.put(tag.getKey(), tag.getValue());
        }
        return values;
    }
}
