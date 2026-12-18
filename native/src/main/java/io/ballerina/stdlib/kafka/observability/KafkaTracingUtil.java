/*
 * Copyright (c) 2020, WSO2 Inc. (http://www.wso2.org) All Rights Reserved.
 *
 * WSO2 Inc. licenses this file to you under the Apache License,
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

import io.ballerina.runtime.api.Environment;
import io.ballerina.runtime.api.Module;
import io.ballerina.runtime.api.values.BObject;
import io.ballerina.runtime.observability.ObservabilityConstants;
import io.ballerina.runtime.observability.ObserveUtils;
import io.ballerina.runtime.observability.ObserverContext;
import io.ballerina.runtime.observability.tracer.BSpan;
import io.ballerina.stdlib.kafka.utils.KafkaUtils;
import io.ballerina.stdlib.kafka.utils.ModuleUtils;
import io.opentelemetry.api.trace.StatusCode;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.WeakHashMap;

import static io.ballerina.stdlib.kafka.utils.KafkaConstants.NATIVE_CONSUMER;

/**
 * Providing tracing functionality to Kafka.
 *
 * @since 1.2.0
 */
public class KafkaTracingUtil {

    private static final Logger log = LoggerFactory.getLogger(KafkaTracingUtil.class);
    private static final int MAX_PARTITION_KEY_LENGTH = 128;
    private static final String TRACEPARENT = "traceparent";
    private static final List<String> TRACE_HEADERS = List.of(TRACEPARENT, "tracestate", "baggage");

    // Records handed to the application and not yet committed, per consumer, for the links of a commit.
    private static final Map<KafkaConsumer<?, ?>, Records> RECORDS = Collections.synchronizedMap(new WeakHashMap<>());

    public static void traceResourceInvocation(Environment environment, BObject object, String topic) {
        ObserverContext observerContext = observedContext(environment);
        if (observerContext != null) {
            setTags(observerContext, object);
            observerContext.addTag(KafkaObservabilityConstants.TAG_TOPIC, topic);
        }
    }

    public static void traceResourceInvocation(Environment environment, BObject object) {
        ObserverContext observerContext = observedContext(environment);
        if (observerContext != null) {
            setTags(observerContext, object);
        }
    }

    public static ObserverContext injectTraceContext(Environment env, ProducerRecord<?, byte[]> record,
                                                     KafkaEventObserver observer) {
        try {
            ObserverContext context = observedContext(env);
            BSpan span = spanOf(context);
            if (span == null) {
                return null;
            }
            for (Map.Entry<String, String> entry : span.extractContextAsHttpHeaders().entrySet()) {
                if (record.headers().lastHeader(entry.getKey()) == null) {
                    record.headers().add(entry.getKey(), entry.getValue().getBytes(StandardCharsets.UTF_8));
                }
            }
            Map<String, String> tags = eventSpanTags(observer, record.topic());
            tags.put(KafkaEventObserverContext.TAG_EVENT_SIZE,
                    String.valueOf(record.value() == null ? 0 : record.value().length));
            if (record.partition() != null) {
                tags.put(KafkaEventObserverContext.TAG_DESTINATION_PARTITION, String.valueOf(record.partition()));
            }
            if (record.key() instanceof byte[] key) {
                putPartitionKey(tags, key);
            }
            span.addTags(tags);
            return context;
        } catch (Throwable t) {
            log.debug("Failed to inject trace context into a Kafka record", t);
            return null;
        }
    }

    public static void tagSendSpan(ObserverContext context, RecordMetadata metadata) {
        BSpan span = spanOf(context);
        if (span == null || metadata == null) {
            return;
        }
        try {
            Map<String, String> tags = new HashMap<>();
            tags.put(KafkaEventObserverContext.TAG_DESTINATION_PARTITION, String.valueOf(metadata.partition()));
            if (metadata.hasOffset()) {
                tags.put(KafkaEventObserverContext.TAG_EVENT_POSITION, String.valueOf(metadata.offset()));
            }
            span.addTags(tags);
        } catch (Throwable t) {
            log.debug("Failed to tag the send span", t);
        }
    }

    // A link to a send, for the commit or rollback span of the producer's transaction.
    public static List<KafkaSpanLink> sendLinks(ObserverContext sendContext, String topic) {
        BSpan span = spanOf(sendContext);
        if (span == null) {
            return List.of();
        }
        try {
            return List.of(new KafkaSpanLink(span.extractContextAsHttpHeaders(),
                    Map.of(KafkaEventObserverContext.TAG_DESTINATION_NAME, topic)));
        } catch (Throwable t) {
            log.debug("Failed to link a Kafka send to its transaction", t);
            return List.of();
        }
    }

    public static void traceClientReceive(ObserverContext context, KafkaConsumer<?, ?> consumer,
                                          ConsumerRecords<?, ?> records, KafkaEventObserver observer,
                                          boolean autoCommit) {
        BSpan span = ObserveUtils.isTracingEnabled() ? spanOf(context) : null;
        if (span == null || records == null || records.isEmpty()) {
            return;
        }
        try {
            Map<String, String> tags = eventSpanTags(observer, topicsOf(records));
            tags.put(KafkaEventObserverContext.TAG_CONSUMER_GROUP, observer.getConsumerGroup());
            tags.put(KafkaObservabilityConstants.TAG_EVENT_BATCH_SIZE, String.valueOf(records.count()));
            span.addTags(tags);
            addProducerLinks(span, records);
            if (!autoCommit) {
                trackRecords(consumer, records, span);
            }
        } catch (Throwable t) {
            log.debug("Failed to trace the poll", t);
        }
    }

    public static Map<String, Object> createStrandProperties(BObject listener, ConsumerRecords<?, ?> records,
                                                             KafkaEventObserver observer) {
        if (!ObserveUtils.isObservabilityEnabled()) {
            return null;
        }
        try {
            ObserverContext observerContext;
            if (ObserveUtils.isTracingEnabled()) {
                KafkaConsumer<?, ?> consumer = (KafkaConsumer<?, ?>) listener.getNativeData(NATIVE_CONSUMER);
                observerContext = new KafkaRecordsObserverContext(KafkaUtils.getClientId(listener),
                        KafkaUtils.getBootstrapServers(listener), records, observer,
                        KafkaUtils.getAutoCommitConfig(listener) ? null : consumer);
            } else {
                observerContext = new ObserverContext();
            }
            observer.tagRuntimeContext(observerContext, KafkaEventObserver.singleTopic(records));
            Map<String, Object> properties = new HashMap<>();
            properties.put(ObservabilityConstants.KEY_OBSERVER_CONTEXT, observerContext);
            return properties;
        } catch (Throwable t) {
            log.debug("Failed to create strand properties", t);
            return null;
        }
    }

    // consumer is the consumer whose commit settles these records, or null when they are committed automatically
    static void traceListenerReceive(BSpan span, ConsumerRecords<?, ?> records, KafkaEventObserver observer,
                                     KafkaConsumer<?, ?> consumer) {
        if (span == null || records == null || records.isEmpty()) {
            return;
        }
        try {
            Map<String, String> tags = eventSpanTags(observer, topicsOf(records));
            tags.put(KafkaEventObserverContext.TAG_CONSUMER_GROUP, observer.getConsumerGroup());
            tags.put(KafkaEventObserverContext.TAG_HANDLER_NAME, KafkaMetricsUtil.HANDLER_ON_CONSUMER_RECORD);
            tags.put(KafkaObservabilityConstants.TAG_EVENT_BATCH_SIZE, String.valueOf(records.count()));
            if (records.count() == 1) {
                ConsumerRecord<?, ?> record = records.iterator().next();
                tags.put(KafkaEventObserverContext.TAG_DESTINATION_PARTITION, String.valueOf(record.partition()));
                tags.put(KafkaEventObserverContext.TAG_EVENT_POSITION, String.valueOf(record.offset()));
                tags.put(KafkaEventObserverContext.TAG_EVENT_SIZE,
                        String.valueOf(Math.max(0, record.serializedValueSize())));
                if (record.timestamp() > 0) {
                    tags.put(KafkaEventObserverContext.TAG_EVENT_CREATED, String.valueOf(record.timestamp()));
                }
                if (record.key() instanceof byte[] key) {
                    putPartitionKey(tags, key);
                }
            }
            span.addTags(tags);
            // One record is the parent of the handler span; several records cannot all be parents, so they are links.
            if (records.count() > 1) {
                addProducerLinks(span, records);
            }
            if (consumer != null) {
                trackRecords(consumer, records, span);
            }
        } catch (Throwable t) {
            log.debug("Failed to trace the listener dispatch", t);
        }
    }

    // The commit span links to the spans that received the records it commits; committed is null for a commit
    // of everything consumed.
    public static void traceCommit(Environment environment, KafkaConsumer<?, ?> consumer,
                                   KafkaEventObserver observer, Map<TopicPartition, Long> committed) {
        if (!ObserveUtils.isTracingEnabled()) {
            return;
        }
        try {
            Records records = RECORDS.get(consumer);
            Settlement settlement = records == null ? new Settlement(List.of(), true) : records.settle(committed);
            ObserverContext observerContext = observedContext(environment);
            BSpan span = spanOf(observerContext);
            if (span == null) {
                return;
            }
            Set<String> topics = new TreeSet<>();
            settlement.records().forEach(received -> topics.add(received.topic()));
            if (committed != null) {
                committed.keySet().forEach(partition -> topics.add(partition.topic()));
            }
            Map<String, String> tags = eventSpanTags(observer, KafkaEventObserver.pollDestination(topics));
            tags.put(KafkaEventObserverContext.TAG_CONSUMER_GROUP, observer.getConsumerGroup());
            tags.put(KafkaEventObserverContext.TAG_EVENT_STAGE, KafkaMetricsUtil.STAGE_SETTLED);
            tags.put(KafkaEventObserverContext.TAG_EVENT_OUTCOME, KafkaMetricsUtil.OUTCOME_ACCEPTED);
            // The records it commits that the connector tracked; left out when a commit covers a dropped one.
            if (settlement.complete()) {
                tags.put(KafkaObservabilityConstants.TAG_EVENT_BATCH_SIZE, String.valueOf(settlement.size()));
            }
            span.addTags(tags);
            // No link to the handler the commit runs in: it is already the parent.
            Map<String, String> parentContext = traceContextOfParent(observerContext);
            settlement.receiveLinks().stream().filter(link -> !link.pointsTo(parentContext))
                    .limit(KafkaObservabilityConstants.MAX_SPAN_LINKS)
                    .forEach(link -> link.addTo(span));
        } catch (Throwable t) {
            log.debug("Failed to trace a Kafka commit", t);
        }
    }

    // Records at or after the offset go back to Kafka, after a seek or a rebalance, and will be received again.
    public static void releaseRecords(KafkaConsumer<?, ?> consumer, Collection<TopicPartition> partitions,
                                      long offset) {
        try {
            Records records = consumer == null ? null : RECORDS.get(consumer);
            if (records != null) {
                records.release(partitions, offset);
            }
        } catch (Throwable t) {
            log.debug("Failed to release tracked Kafka records", t);
        }
    }

    public static void forgetConsumer(KafkaConsumer<?, ?> consumer) {
        if (consumer != null) {
            RECORDS.remove(consumer);
        }
    }

    public static void finishSpan(BSpan span, boolean failed) {
        if (span == null) {
            return;
        }
        try {
            if (failed) {
                span.addTag(ObservabilityConstants.TAG_KEY_ERROR, ObservabilityConstants.TAG_TRUE_VALUE);
                span.setStatus(StatusCode.ERROR);
            }
            span.finishSpan();
        } catch (Throwable t) {
            log.debug("Failed to finish a Kafka span", t);
        }
    }

    // Named like the spans the runtime starts for the module's calls: <org>/<module>/<object>:<action>.
    static String operationName(String objectName, String action) {
        Module module = ModuleUtils.getModule();
        String prefix = module == null ? KafkaObservabilityConstants.MODULE_ORG_NAME
                : module.getOrg() + "/" + module.getName();
        return prefix + "/" + objectName + ":" + action;
    }

    // The trace context headers of a received record; empty when it carries no traceparent.
    static Map<String, String> traceHeadersOf(Headers headers) {
        Map<String, String> traceHeaders = new HashMap<>();
        if (headers == null || headers.lastHeader(TRACEPARENT) == null) {
            return traceHeaders;
        }
        for (String key : TRACE_HEADERS) {
            Header header = headers.lastHeader(key);
            if (header != null && header.value() != null) {
                traceHeaders.put(key, new String(header.value(), StandardCharsets.UTF_8));
            }
        }
        return traceHeaders;
    }

    static Map<String, String> eventSpanTags(KafkaEventObserver observer, String destination) {
        Map<String, String> tags = new HashMap<>();
        tags.put(KafkaEventObserverContext.TAG_MODULE, KafkaMetricsUtil.MODULE_KAFKA);
        tags.put(KafkaEventObserverContext.TAG_PROTOCOL, KafkaMetricsUtil.PROTOCOL_KAFKA);
        tags.put(KafkaEventObserverContext.TAG_TYPE, observer.getType());
        tags.put(KafkaEventObserverContext.TAG_DESTINATION_TEMPLATE, destination);
        tags.put(KafkaEventObserverContext.TAG_DESTINATION_NAME, destination);
        tags.put(KafkaEventObserverContext.TAG_DESTINATION_KIND, KafkaMetricsUtil.DESTINATION_KIND_TOPIC);
        tags.put(KafkaEventObserverContext.TAG_SERVER_ADDRESS, observer.getServerAddress());
        tags.put(KafkaEventObserverContext.TAG_SERVER_PORT, observer.getServerPort());
        return tags;
    }

    // Null when tracing is off or the call is not observed. A new context is not created: one without a span
    // becomes the parent of the next observed call on the strand, which then fails to start.
    private static ObserverContext observedContext(Environment environment) {
        return ObserveUtils.isTracingEnabled() ? ObserveUtils.getObserverContextOfCurrentFrame(environment) : null;
    }

    private static BSpan spanOf(ObserverContext observerContext) {
        return observerContext == null ? null : observerContext.getSpan();
    }

    private static Map<String, String> traceContextOfParent(ObserverContext observerContext) {
        BSpan parentSpan = observerContext == null ? null : spanOf(observerContext.getParent());
        return parentSpan == null ? Map.of() : parentSpan.extractContextAsHttpHeaders();
    }

    private static void setTags(ObserverContext observerContext, BObject object) {
        observerContext.addTag(KafkaObservabilityConstants.TAG_URL, KafkaUtils.getBootstrapServers(object));
        observerContext.addTag(KafkaObservabilityConstants.TAG_CLIENT_ID, KafkaUtils.getClientId(object));
    }

    private static void addProducerLinks(BSpan span, ConsumerRecords<?, ?> records) {
        int links = 0;
        for (ConsumerRecord<?, ?> record : records) {
            if (links == KafkaObservabilityConstants.MAX_SPAN_LINKS) {
                return;
            }
            Map<String, String> traceContext = traceHeadersOf(record.headers());
            if (!traceContext.isEmpty()) {
                new KafkaSpanLink(traceContext, recordAttributes(record)).addTo(span);
                links++;
            }
        }
    }

    private static Map<String, String> recordAttributes(ConsumerRecord<?, ?> record) {
        Map<String, String> attributes = new HashMap<>();
        attributes.put(KafkaEventObserverContext.TAG_DESTINATION_NAME, record.topic());
        attributes.put(KafkaEventObserverContext.TAG_DESTINATION_PARTITION, String.valueOf(record.partition()));
        attributes.put(KafkaEventObserverContext.TAG_EVENT_POSITION, String.valueOf(record.offset()));
        return attributes;
    }

    // Tracks the records against the span that received them, so that a commit can link to it.
    private static void trackRecords(KafkaConsumer<?, ?> consumer, ConsumerRecords<?, ?> records, BSpan span) {
        Map<String, String> traceContext = span.extractContextAsHttpHeaders();
        Records tracked = RECORDS.computeIfAbsent(consumer, c -> new Records());
        for (ConsumerRecord<?, ?> record : records) {
            tracked.track(new TopicPartition(record.topic(), record.partition()), record.offset(),
                    new Received(traceContext, record.topic()));
        }
    }

    private static String topicsOf(ConsumerRecords<?, ?> records) {
        Set<String> topics = new LinkedHashSet<>();
        for (TopicPartition partition : records.partitions()) {
            topics.add(partition.topic());
        }
        return KafkaEventObserver.pollDestination(topics);
    }

    private static void putPartitionKey(Map<String, String> tags, byte[] key) {
        if (key == null || key.length == 0) {
            return;
        }
        String value = new String(key, StandardCharsets.UTF_8);
        tags.put(KafkaEventObserverContext.TAG_EVENT_KEY, value.length() > MAX_PARTITION_KEY_LENGTH
                ? value.substring(0, MAX_PARTITION_KEY_LENGTH) : value);
    }

    private KafkaTracingUtil() {
    }

    // A tracked record: the trace context of the span that received it, and its topic.
    record Received(Map<String, String> traceContext, String topic) {

        Received {
            traceContext = Map.copyOf(traceContext);
        }
    }

    // The records a commit settled; complete is false when it covers a record dropped at the tracking limit.
    record Settlement(List<Received> records, boolean complete) {

        int size() {
            return records.size();
        }

        List<KafkaSpanLink> receiveLinks() {
            Map<String, KafkaSpanLink> links = new LinkedHashMap<>();
            Map<String, Integer> counts = new HashMap<>();
            Map<String, Set<String>> topics = new HashMap<>();
            for (Received received : records) {
                String spanId = new KafkaSpanLink(received.traceContext(), Map.of()).spanId();
                if (spanId == null) {
                    continue;
                }
                counts.merge(spanId, 1, Integer::sum);
                topics.computeIfAbsent(spanId, id -> new TreeSet<>()).add(received.topic());
                links.putIfAbsent(spanId, new KafkaSpanLink(received.traceContext(), Map.of()));
            }
            List<KafkaSpanLink> result = new ArrayList<>();
            links.forEach((spanId, link) -> result.add(new KafkaSpanLink(link.traceContext(), Map.of(
                    KafkaEventObserverContext.TAG_DESTINATION_NAME,
                    KafkaEventObserver.pollDestination(topics.get(spanId)),
                    KafkaObservabilityConstants.TAG_EVENT_BATCH_SIZE, String.valueOf(counts.get(spanId))))));
            return result;
        }
    }

    // Uncommitted records of one consumer. Past the limit, the lowest offset of the largest partition is dropped.
    static final class Records {

        private final Map<TopicPartition, TreeMap<Long, Received>> partitions = new HashMap<>();
        // Dropped offsets per partition that no commit has covered yet.
        private final Map<TopicPartition, Dropped> dropped = new HashMap<>();
        private int size = 0;

        synchronized void track(TopicPartition partition, long offset, Received received) {
            if (partitions.computeIfAbsent(partition, p -> new TreeMap<>()).put(offset, received) == null) {
                size++;
            }
            while (size > KafkaObservabilityConstants.MAX_TRACKED_RECORDS) {
                Map.Entry<TopicPartition, TreeMap<Long, Received>> largest = null;
                for (Map.Entry<TopicPartition, TreeMap<Long, Received>> entry : partitions.entrySet()) {
                    if (largest == null || entry.getValue().size() > largest.getValue().size()) {
                        largest = entry;
                    }
                }
                long lowest = largest.getValue().pollFirstEntry().getKey();
                size--;
                dropped.merge(largest.getKey(), new Dropped(lowest, lowest), Dropped::merge);
            }
        }

        // committed: next offset to consume per partition, or null for all records.
        synchronized Settlement settle(Map<TopicPartition, Long> committed) {
            List<Received> settled = new ArrayList<>();
            boolean complete = true;
            Map<TopicPartition, Long> upTo = committed;
            if (upTo == null) {
                upTo = new HashMap<>();
                for (TopicPartition partition : partitions.keySet()) {
                    upTo.put(partition, Long.MAX_VALUE);
                }
                for (TopicPartition partition : dropped.keySet()) {
                    upTo.putIfAbsent(partition, Long.MAX_VALUE);
                }
            }
            for (Map.Entry<TopicPartition, Long> entry : upTo.entrySet()) {
                TopicPartition partition = entry.getKey();
                long offset = entry.getValue();
                Dropped uncovered = dropped.get(partition);
                if (uncovered != null && uncovered.from() < offset) {
                    complete = false;
                    if (uncovered.to() < offset) {
                        dropped.remove(partition);
                    } else {
                        dropped.put(partition, new Dropped(offset, uncovered.to()));
                    }
                }
                TreeMap<Long, Received> received = partitions.get(partition);
                if (received == null) {
                    continue;
                }
                Map<Long, Received> below = received.headMap(offset);
                settled.addAll(below.values());
                size -= below.size();
                below.clear();
                if (received.isEmpty()) {
                    partitions.remove(partition);
                }
            }
            return new Settlement(settled, complete);
        }

        // Records at or after the offset will be received again, so they no longer belong to a commit; dropped
        // offsets below it still do.
        synchronized void release(Collection<TopicPartition> released, long offset) {
            for (TopicPartition partition : released) {
                Dropped uncovered = dropped.get(partition);
                if (uncovered != null && uncovered.to() >= offset) {
                    if (uncovered.from() >= offset) {
                        dropped.remove(partition);
                    } else {
                        dropped.put(partition, new Dropped(uncovered.from(), offset - 1));
                    }
                }
                TreeMap<Long, Received> received = partitions.get(partition);
                if (received == null) {
                    continue;
                }
                Map<Long, Received> after = received.tailMap(offset);
                size -= after.size();
                after.clear();
                if (received.isEmpty()) {
                    partitions.remove(partition);
                }
            }
        }

        synchronized int size() {
            return size;
        }

        // Lowest and highest dropped offsets not yet covered; the lowest can only be bounded after a partial commit.
        private record Dropped(long from, long to) {

            Dropped merge(Dropped other) {
                return new Dropped(Math.min(from, other.from), Math.max(to, other.to));
            }
        }
    }
}
