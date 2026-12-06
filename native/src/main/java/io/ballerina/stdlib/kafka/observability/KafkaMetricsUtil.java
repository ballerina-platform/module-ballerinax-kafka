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

import io.ballerina.runtime.api.values.BObject;
import io.ballerina.runtime.observability.ObserveUtils;
import io.ballerina.runtime.observability.metrics.DefaultMetricRegistry;
import io.ballerina.runtime.observability.metrics.Gauge;
import io.ballerina.runtime.observability.metrics.MetricId;
import io.ballerina.runtime.observability.metrics.MetricRegistry;
import io.ballerina.runtime.observability.metrics.StatisticConfig;
import io.ballerina.stdlib.kafka.utils.KafkaUtils;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectOutputStream;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Set;

/**
 * Providing metrics functionality to the Kafka connector.
 *
 * @since 1.2.0
 */
public class KafkaMetricsUtil {

    private static final MetricRegistry metricRegistry = DefaultMetricRegistry.getInstance();
    private static final Logger log = LoggerFactory.getLogger(KafkaMetricsUtil.class);

    // No module prefix: the module is a tag, so one query spans every event connector
    private static final String[] METRIC_EVENTS = {
            "event_total", "Events finishing each stage of their lifecycle"};
    private static final String[] METRIC_EVENT_BYTES_TRANSFERRED = {
            "event_bytes_transferred_total", "Total payload bytes moved"};
    private static final String[] METRIC_DATABINDING_DURATION = {
            "event_databinding_duration_seconds", "Time taken to bind received payloads to the handler's type"};
    private static final String[] METRIC_INTERNAL_OPERATION_DURATION = {
            "event_internal_operation_duration_seconds", "Time taken by calls the connector makes on its own"};
    private static final String[] METRIC_INPROGRESS = {
            "event_inprogress", "Events taken from the source but not yet finished"};
    private static final String[] METRIC_LINKS_ACTIVE = {
            "event_links_active", "Links to the Kafka broker that are currently up"};

    private static final StatisticConfig DURATION_STATISTIC_CONFIG = StatisticConfig.builder()
            .percentiles(0.5, 0.75, 0.9, 0.95, 0.99)
            .expiry(Duration.ofMinutes(5))
            .buckets(10)
            .build();
    // A gauge built with no statistic config is emitted as one series; the default config emits twelve
    private static final StatisticConfig[] NO_STATISTICS = new StatisticConfig[0];

    // Tag value for a key that does not apply, so every series of a metric has the same keys
    public static final String NONE = "none";
    public static final String OTHER_ERROR = "_OTHER";

    public static final String MODULE_KAFKA = "kafka";
    public static final String PROTOCOL_KAFKA = "kafka";
    public static final String TYPE_CLIENT = "client";
    public static final String TYPE_LISTENER = "listener";
    public static final String DESTINATION_KIND_TOPIC = "topic";
    public static final String EVENT_TYPE_MESSAGE = "message";
    public static final String HANDLER_ON_CONSUMER_RECORD = "onConsumerRecord";

    public static final String DIRECTION_INBOUND = "inbound";
    public static final String DIRECTION_OUTBOUND = "outbound";

    public static final String STAGE_RECEIVED = "received";
    public static final String STAGE_PUBLISHED = "published";
    public static final String STAGE_SETTLED = "settled";

    public static final String OUTCOME_SUCCESS = "success";
    public static final String OUTCOME_FAILURE = "failure";
    public static final String OUTCOME_SKIPPED = "skipped";
    public static final String OUTCOME_ACCEPTED = "accepted";
    public static final String OUTCOME_RELEASED = "released";

    public static final String REASON_VALIDATION_FAILED = "validation_failed";
    public static final String REASON_COMMIT_FAILED = "commit_failed";
    public static final String REASON_LOCK_LOST = "lock_lost";

    public static final String INPROGRESS_BUFFERED = "buffered";
    public static final String INPROGRESS_INFLIGHT = "inflight";

    public static final String LINK_CONNECTION = "connection";

    public static final String OPERATION_POLL = "poll";
    public static final String OPERATION_COMMIT = "commit";

    // Resolved once, on first use, and safely published by class initialisation
    private static final class InstanceUrlHolder {
        static final String VALUE = resolve();

        private static String resolve() {
            try {
                return InetAddress.getLocalHost().getHostName();
            } catch (Exception e) {
                return null;
            }
        }
    }

    public static String getInstanceUrl() {
        return InstanceUrlHolder.VALUE;
    }

    /**
     * Reports a new producer connection.
     *
     * @param producerObject producerObject.
     */
    public static void reportNewProducer(BObject producerObject) {
        if (!ObserveUtils.isMetricsEnabled()) {
            return;
        }
        KafkaObserverContext observerContext = new KafkaObserverContext(KafkaObservabilityConstants.CONTEXT_PRODUCER,
                                                                        KafkaUtils.getClientId(producerObject),
                                                                        KafkaUtils.getBootstrapServers(producerObject));
        incrementGauge(observerContext, KafkaObservabilityConstants.METRIC_PUBLISHERS[0],
                       KafkaObservabilityConstants.METRIC_PUBLISHERS[1]);
    }

    /**
     * Reports a new consumer connection.
     *
     * @param consumerObject consumer object
     */
    public static void reportNewConsumer(BObject consumerObject) {
        if (!ObserveUtils.isMetricsEnabled()) {
            return;
        }
        KafkaObserverContext observerContext = new KafkaObserverContext(KafkaObservabilityConstants.CONTEXT_CONSUMER,
                                                                        KafkaUtils.getClientId(consumerObject),
                                                                        KafkaUtils.getBootstrapServers(consumerObject));
        incrementGauge(observerContext, KafkaObservabilityConstants.METRIC_CONSUMERS[0],
                       KafkaObservabilityConstants.METRIC_CONSUMERS[1]);
    }

    /**
     * Reports a producer disconnection.
     *
     * @param producerObject producer object.
     */
    public static void reportProducerClose(BObject producerObject) {
        if (!ObserveUtils.isMetricsEnabled()) {
            return;
        }
        KafkaObserverContext observerContext = new KafkaObserverContext(KafkaObservabilityConstants.CONTEXT_PRODUCER,
                                                                        KafkaUtils.getClientId(producerObject),
                                                                        KafkaUtils.getBootstrapServers(producerObject));
        decrementGauge(observerContext, KafkaObservabilityConstants.METRIC_PUBLISHERS[0],
                       KafkaObservabilityConstants.METRIC_PUBLISHERS[1]);
    }

    /**
     * Reports a consumer close.
     *
     * @param consumerObject consumer object.
     */
    public static void reportConsumerClose(BObject consumerObject) {
        if (!ObserveUtils.isMetricsEnabled()) {
            return;
        }
        KafkaObserverContext observerContext = new KafkaObserverContext(KafkaObservabilityConstants.CONTEXT_CONSUMER,
                                                                        KafkaUtils.getClientId(consumerObject),
                                                                        KafkaUtils.getBootstrapServers(consumerObject));
        decrementGauge(observerContext, KafkaObservabilityConstants.METRIC_CONSUMERS[0],
                       KafkaObservabilityConstants.METRIC_CONSUMERS[1]);
    }

    /**
     * Reports a message being published by a Kafka producer.
     *
     * @param producerObject producer object.
     * @param topic          Subject the message is published to.
     * @param value          Message object.
     */
    public static void reportPublish(BObject producerObject, String topic, Object value) {
        if (!ObserveUtils.isMetricsEnabled()) {
            return;
        }
        KafkaObserverContext observerContext = new KafkaObserverContext(KafkaObservabilityConstants.CONTEXT_PRODUCER,
                                                                        KafkaUtils.getClientId(producerObject),
                                                                        KafkaUtils.getBootstrapServers(producerObject),
                                                                        topic);
        int size = getMessageSize(value);
        reportPublish(observerContext, size);
    }

    private static int getMessageSize(Object message) {
        int size = 0;
        if (message instanceof String) {
            byte[] bytes = ((String) message).getBytes(StandardCharsets.UTF_8);
            size = bytes.length;
        } else if (message instanceof Long || message instanceof Double) {
            size = Double.BYTES;
        } else if (message instanceof byte[]) {
            size = ((byte[]) message).length;
        } else {
            try (ByteArrayOutputStream bos = new ByteArrayOutputStream()) {
                ObjectOutputStream oos = new ObjectOutputStream(bos);
                oos.writeObject(message);
                oos.flush();
                byte[] data = bos.toByteArray();
                size = data.length;
            } catch (IOException e) {
                LoggerFactory.getLogger(KafkaMetricsUtil.class).error(e.getMessage());
            }
        }
        return size;
    }

    /**
     * Reports a consumer subscribing to a subject.
     *
     * @param consumerObject Consumer object.
     * @param topicsList     List of topics that the consumer subscribes to.
     */
    public static void reportBulkSubscription(BObject consumerObject, Set<String> topicsList) {
        if (!ObserveUtils.isMetricsEnabled()) {
            return;
        }
        for (String topic : topicsList) {
            reportSubscription(consumerObject, topic);
        }
    }

    /**
     * Reports a consumer subscribing to a topic.
     *
     * @param consumerObject Consumer object.
     * @param topic          Topic that the consumer subscribes to.
     */
    public static void reportSubscription(BObject consumerObject, String topic) {
        if (!ObserveUtils.isMetricsEnabled()) {
            return;
        }
        KafkaObserverContext observerContext = new KafkaObserverContext(KafkaObservabilityConstants.CONTEXT_CONSUMER,
                                                                        KafkaUtils.getClientId(consumerObject),
                                                                        KafkaUtils.getBootstrapServers(consumerObject),
                                                                        topic);
        setGauge(observerContext, KafkaObservabilityConstants.METRIC_SUBSCRIPTION[0],
                 KafkaObservabilityConstants.METRIC_SUBSCRIPTION[1], 1);
    }

    /**
     * Reports a consumer unsubscribing from a subject.
     *
     * @param consumerObject Consumer object.
     * @param topic          Subject that the consumer unsubscribes from.
     */
    public static void reportUnsubscription(BObject consumerObject, String topic) {
        if (!ObserveUtils.isMetricsEnabled()) {
            return;
        }
        KafkaObserverContext observerContext = new KafkaObserverContext(KafkaObservabilityConstants.CONTEXT_CONSUMER,
                                                                        KafkaUtils.getClientId(consumerObject),
                                                                        KafkaUtils.getBootstrapServers(consumerObject),
                                                                        topic);
        resetGauge(observerContext, KafkaObservabilityConstants.METRIC_SUBSCRIPTION[0],
                   KafkaObservabilityConstants.METRIC_SUBSCRIPTION[1]);
    }

    /**
     * Reports a consumer unsubscribing from multiple topics.
     *
     * @param consumerObject Consumer object.
     * @param topics         Subjects that the consumer unsubscribes from.
     */
    public static void reportBulkUnsubscription(BObject consumerObject, Set<String> topics) {
        if (!ObserveUtils.isMetricsEnabled()) {
            return;
        }
        for (String subject : topics) {
            KafkaMetricsUtil.reportUnsubscription(consumerObject, subject);
        }
    }

    /**
     * Reports a message consumption of a consumer.
     *
     * @param consumerObject Consumer object.
     * @param topic          Subject that the consumer receives the message from.
     * @param value          Value of the received Kafka record.
     */
    public static void reportConsume(BObject consumerObject, String topic, Object value) {
        if (!ObserveUtils.isMetricsEnabled()) {
            return;
        }
        KafkaObserverContext observerContext = new KafkaObserverContext(KafkaObservabilityConstants.CONTEXT_CONSUMER,
                                                                        KafkaUtils.getClientId(consumerObject),
                                                                        KafkaUtils.getBootstrapServers(consumerObject),
                                                                        topic);
        int size = getMessageSize(value);
        reportConsume(observerContext, size);
    }

    /**
     * Reports a consumer consuming a record of messages.
     *
     * @param consumerObject Consumer object.
     * @param records        Records
     */
    public static void reportConsume(BObject consumerObject, ConsumerRecords records) {
        if (!ObserveUtils.isMetricsEnabled()) {
            return;
        }
        for (Object record : records) {
            KafkaMetricsUtil.reportConsume(consumerObject, ((ConsumerRecord) record).topic(),
                                           ((ConsumerRecord) record).serializedValueSize());
        }
    }

    /**
     * Reports an error generated by a producer. This method is called when the URL/subject of the current producer is
     * unknown. e.g. when a Kafka connection doesn't exist for a producer.
     *
     * @param producerObject Producer object.
     * @param errorType      Type of the error.
     */
    public static void reportProducerError(BObject producerObject, String errorType) {
        if (!ObserveUtils.isMetricsEnabled()) {
            return;
        }
        reportError(KafkaObservabilityConstants.CONTEXT_PRODUCER, producerObject, errorType);
    }

    /**
     * Reports an error generated by a consumer. This method is called when the URL/subject of the current consumer is
     * unknown. e.g. when a Kafka connection doesn't exist for a consumer.
     *
     * @param errorType type of the error.
     */
    public static void reportConsumerError(String errorType) {
        if (!ObserveUtils.isMetricsEnabled()) {
            return;
        }
        reportError(KafkaObservabilityConstants.CONTEXT_CONSUMER, errorType);
    }

    /**
     * Reports an error generated by a consumer. This method is called when the URL/subject of the current consumer is
     * unknown. e.g. when a Kafka connection doesn't exist for a consumer.
     *
     * @param consumerObject Consumer object.
     * @param errorType      Type of the error.
     */
    public static void reportConsumerError(BObject consumerObject, String errorType) {
        if (!ObserveUtils.isMetricsEnabled()) {
            return;
        }
        reportError(KafkaObservabilityConstants.CONTEXT_CONSUMER, consumerObject, errorType);
    }

    /**
     * Reports an error generated by a consumer.
     *
     * @param consumerObject Consumer object.
     * @param topic          Subject that the consumer is subscribed to.
     * @param errorType      Type of the error.
     */
    public static void reportConsumerError(BObject consumerObject, String topic, String errorType) {
        if (!ObserveUtils.isMetricsEnabled()) {
            return;
        }
        reportError(consumerObject, topic, KafkaObservabilityConstants.CONTEXT_CONSUMER, errorType);
    }

    private static void reportPublish(KafkaObserverContext observerContext, int size) {
        incrementCounter(observerContext, KafkaObservabilityConstants.METRIC_PUBLISHED[0],
                         KafkaObservabilityConstants.METRIC_PUBLISHED[1]);
        incrementCounter(observerContext, KafkaObservabilityConstants.METRIC_PUBLISHED_SIZE[0],
                         KafkaObservabilityConstants.METRIC_PUBLISHED_SIZE[1], size);
    }

    private static void reportConsume(KafkaObserverContext observerContext, int size) {
        incrementCounter(observerContext, KafkaObservabilityConstants.METRIC_CONSUMED[0],
                         KafkaObservabilityConstants.METRIC_CONSUMED[1]);
        incrementCounter(observerContext, KafkaObservabilityConstants.METRIC_CONSUMED_SIZE[0],
                         KafkaObservabilityConstants.METRIC_CONSUMED_SIZE[1], size);
    }

    public static void reportError(String context, String errorType) {
        KafkaObserverContext observerContext = new KafkaObserverContext(context);
        observerContext.addTag(KafkaObservabilityConstants.TAG_ERROR_TYPE, errorType);
        incrementCounter(observerContext, KafkaObservabilityConstants.METRIC_ERRORS[0],
                         KafkaObservabilityConstants.METRIC_ERRORS[1]);
    }

    public static void reportError(String context, BObject object, String errorType) {
        KafkaObserverContext observerContext = new KafkaObserverContext(context,
                                                                        KafkaUtils.getClientId(object),
                                                                        KafkaUtils.getBootstrapServers(object));
        observerContext.addTag(KafkaObservabilityConstants.TAG_ERROR_TYPE, errorType);
        incrementCounter(observerContext, KafkaObservabilityConstants.METRIC_ERRORS[0],
                         KafkaObservabilityConstants.METRIC_ERRORS[1]);
    }

    public static void reportError(BObject object, String topic, String context, String errorType) {
        KafkaObserverContext observerContext = new KafkaObserverContext(context,
                                                                        KafkaUtils.getClientId(object),
                                                                        KafkaUtils.getBootstrapServers(object),
                                                                        topic);
        observerContext.addTag(KafkaObservabilityConstants.TAG_ERROR_TYPE, errorType);
        incrementCounter(observerContext, KafkaObservabilityConstants.METRIC_ERRORS[0],
                         KafkaObservabilityConstants.METRIC_ERRORS[1]);
    }

    private static void incrementCounter(KafkaObserverContext observerContext, String name, String desc) {
        incrementCounter(observerContext, name, desc, 1);
    }

    private static void incrementCounter(KafkaObserverContext observerContext, String name, String desc, int amount) {
        if (metricRegistry == null) {
            return;
        }
        metricRegistry.counter(new MetricId(
                KafkaObservabilityConstants.CONNECTOR_NAME + "_" + name, desc, observerContext.getAllTags()))
                .increment(amount);
    }

    private static void incrementGauge(KafkaObserverContext observerContext, String name, String desc) {
        if (metricRegistry == null) {
            return;
        }
        metricRegistry.gauge(new MetricId(
                KafkaObservabilityConstants.CONNECTOR_NAME + "_" + name, desc, observerContext.getAllTags()))
                .increment();
    }

    private static void decrementGauge(KafkaObserverContext observerContext, String name, String desc) {
        if (metricRegistry == null) {
            return;
        }
        metricRegistry.gauge(new MetricId(
                KafkaObservabilityConstants.CONNECTOR_NAME + "_" + name, desc, observerContext.getAllTags()))
                .decrement();
    }

    private static void setGauge(KafkaObserverContext observerContext, String name, String desc, int value) {
        if (metricRegistry == null) {
            return;
        }
        metricRegistry.gauge(new MetricId(
                KafkaObservabilityConstants.CONNECTOR_NAME + "_" + name, desc, observerContext.getAllTags()))
                .setValue(value);
    }

    private static void resetGauge(KafkaObserverContext observerContext, String name, String desc) {
        if (metricRegistry == null) {
            return;
        }
        metricRegistry.gauge(new MetricId(
                KafkaObservabilityConstants.CONNECTOR_NAME + "_" + name, desc, observerContext.getAllTags()))
                .setValue(0);
    }

    /**
     * Reports events finishing one lifecycle stage on {@code event_total}.
     */
    public static void reportEventStage(KafkaEventObserverContext observerContext, String stage, String outcome,
                                        String reason, String handlerName, long count) {
        if (!ObserveUtils.isMetricsEnabled() || count <= 0) {
            return;
        }
        try {
            observerContext.addTag(KafkaEventObserverContext.TAG_EVENT_STAGE, stage);
            observerContext.addTag(KafkaEventObserverContext.TAG_EVENT_OUTCOME, outcome);
            observerContext.addTag(KafkaEventObserverContext.TAG_EVENT_OUTCOME_REASON, reason != null ? reason : NONE);
            observerContext.addTag(KafkaEventObserverContext.TAG_HANDLER_NAME,
                    handlerName != null ? handlerName : NONE);
            observerContext.addTag(KafkaEventObserverContext.TAG_EVENT_TYPE, EVENT_TYPE_MESSAGE);
            // Kafka has no bulk-load phase
            observerContext.addTag(KafkaEventObserverContext.TAG_EVENT_BACKFILL, NONE);
            metricRegistry.counter(new MetricId(METRIC_EVENTS[0], METRIC_EVENTS[1], observerContext.getAllTags()))
                    .increment(count);
        } catch (Throwable t) {
            log.debug("Failed to report event stage metric", t);
        }
    }

    /**
     * Reports payload bytes moved on {@code event_bytes_transferred_total}.
     */
    public static void reportBytesTransferred(KafkaEventObserverContext observerContext, String direction,
                                              long bytes) {
        if (!ObserveUtils.isMetricsEnabled() || bytes <= 0) {
            return;
        }
        try {
            observerContext.addTag(KafkaEventObserverContext.TAG_DIRECTION, direction);
            metricRegistry.counter(new MetricId(METRIC_EVENT_BYTES_TRANSFERRED[0], METRIC_EVENT_BYTES_TRANSFERRED[1],
                    observerContext.getAllTags())).increment(bytes);
        } catch (Throwable t) {
            log.debug("Failed to report bytes transferred metric", t);
        }
    }

    /**
     * Reports the time taken to bind received payloads before the handler runs.
     */
    public static void reportDatabindingDuration(KafkaEventObserverContext observerContext, String handlerName,
                                                 String errorType, double durationSecs) {
        if (!ObserveUtils.isMetricsEnabled()) {
            return;
        }
        try {
            observerContext.addTag(KafkaEventObserverContext.TAG_HANDLER_NAME, handlerName);
            observerContext.addTag(KafkaEventObserverContext.TAG_ERROR_TYPE, errorType);
            metricRegistry.gauge(new MetricId(METRIC_DATABINDING_DURATION[0], METRIC_DATABINDING_DURATION[1],
                    observerContext.getAllTags()), DURATION_STATISTIC_CONFIG).setValue(durationSecs);
        } catch (Throwable t) {
            log.debug("Failed to report databinding duration metric", t);
        }
    }

    /**
     * Reports the time taken by a call the connector makes on its own, which the runtime does not time.
     */
    public static void reportInternalOperationDuration(KafkaEventObserverContext observerContext,
                                                       String operationType, String errorType, double durationSecs) {
        if (!ObserveUtils.isMetricsEnabled()) {
            return;
        }
        try {
            observerContext.addTag(KafkaEventObserverContext.TAG_OPERATION_TYPE, operationType);
            observerContext.addTag(KafkaEventObserverContext.TAG_ERROR_TYPE, errorType);
            metricRegistry.gauge(new MetricId(METRIC_INTERNAL_OPERATION_DURATION[0],
                    METRIC_INTERNAL_OPERATION_DURATION[1], observerContext.getAllTags()), DURATION_STATISTIC_CONFIG)
                    .setValue(durationSecs);
        } catch (Throwable t) {
            log.debug("Failed to report internal operation duration metric", t);
        }
    }

    /**
     * Changes {@code event_links_active} by {@code delta}. 0 registers the series, so a client that never
     * connects reads 0.
     */
    public static void reportLinksActive(KafkaEventObserverContext observerContext, int delta) {
        if (!ObserveUtils.isMetricsEnabled()) {
            return;
        }
        try {
            observerContext.addTag(KafkaEventObserverContext.TAG_LINK_KIND, LINK_CONNECTION);
            // A connection is to the cluster, not to one topic
            observerContext.addTag(KafkaEventObserverContext.TAG_DESTINATION_TEMPLATE, NONE);
            Gauge gauge = metricRegistry.gauge(new MetricId(METRIC_LINKS_ACTIVE[0], METRIC_LINKS_ACTIVE[1],
                    observerContext.getAllTags()), NO_STATISTICS);
            if (delta > 0) {
                gauge.increment();
            } else if (delta < 0) {
                gauge.decrement();
            }
        } catch (Throwable t) {
            log.debug("Failed to report links active metric", t);
        }
    }

    /**
     * Sets {@code event_inprogress} for one partition.
     */
    public static void reportInProgress(KafkaEventObserverContext observerContext, String inprogressKind,
                                        long count) {
        if (!ObserveUtils.isMetricsEnabled()) {
            return;
        }
        try {
            metricRegistry.gauge(inProgressId(observerContext, inprogressKind), NO_STATISTICS).setValue(count);
        } catch (Throwable t) {
            log.debug("Failed to report in-progress metric", t);
        }
    }

    /**
     * Removes the {@code event_inprogress} series of a partition this consumer no longer owns.
     */
    public static void removeInProgress(KafkaEventObserverContext observerContext, String inprogressKind) {
        if (!ObserveUtils.isMetricsEnabled()) {
            return;
        }
        try {
            metricRegistry.unregister(metricRegistry.gauge(inProgressId(observerContext, inprogressKind),
                    NO_STATISTICS));
        } catch (Throwable t) {
            log.debug("Failed to remove in-progress metric", t);
        }
    }

    private static MetricId inProgressId(KafkaEventObserverContext observerContext, String inprogressKind) {
        observerContext.addTag(KafkaEventObserverContext.TAG_INPROGRESS_KIND, inprogressKind);
        return new MetricId(METRIC_INPROGRESS[0], METRIC_INPROGRESS[1], observerContext.getAllTags());
    }

    private KafkaMetricsUtil() {
    }
}
