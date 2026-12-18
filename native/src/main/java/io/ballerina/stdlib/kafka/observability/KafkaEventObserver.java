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

import io.ballerina.runtime.api.Environment;
import io.ballerina.runtime.api.utils.TypeUtils;
import io.ballerina.runtime.api.values.BError;
import io.ballerina.runtime.api.values.BObject;
import io.ballerina.runtime.observability.ObserveUtils;
import io.ballerina.runtime.observability.ObserverContext;
import io.ballerina.stdlib.kafka.utils.KafkaUtils;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

import static io.ballerina.stdlib.kafka.observability.KafkaMetricsUtil.DIRECTION_INBOUND;
import static io.ballerina.stdlib.kafka.observability.KafkaMetricsUtil.DIRECTION_OUTBOUND;
import static io.ballerina.stdlib.kafka.observability.KafkaMetricsUtil.HANDLER_ON_CONSUMER_RECORD;
import static io.ballerina.stdlib.kafka.observability.KafkaMetricsUtil.INPROGRESS_BUFFERED;
import static io.ballerina.stdlib.kafka.observability.KafkaMetricsUtil.INPROGRESS_INFLIGHT;
import static io.ballerina.stdlib.kafka.observability.KafkaMetricsUtil.MODULE_KAFKA;
import static io.ballerina.stdlib.kafka.observability.KafkaMetricsUtil.NONE;
import static io.ballerina.stdlib.kafka.observability.KafkaMetricsUtil.OPERATION_COMMIT;
import static io.ballerina.stdlib.kafka.observability.KafkaMetricsUtil.OPERATION_POLL;
import static io.ballerina.stdlib.kafka.observability.KafkaMetricsUtil.OTHER_ERROR;
import static io.ballerina.stdlib.kafka.observability.KafkaMetricsUtil.OUTCOME_ACCEPTED;
import static io.ballerina.stdlib.kafka.observability.KafkaMetricsUtil.OUTCOME_FAILURE;
import static io.ballerina.stdlib.kafka.observability.KafkaMetricsUtil.OUTCOME_RELEASED;
import static io.ballerina.stdlib.kafka.observability.KafkaMetricsUtil.OUTCOME_SUCCESS;
import static io.ballerina.stdlib.kafka.observability.KafkaMetricsUtil.PROTOCOL_KAFKA;
import static io.ballerina.stdlib.kafka.observability.KafkaMetricsUtil.REASON_COMMIT_FAILED;
import static io.ballerina.stdlib.kafka.observability.KafkaMetricsUtil.REASON_LOCK_LOST;
import static io.ballerina.stdlib.kafka.observability.KafkaMetricsUtil.REASON_VALIDATION_FAILED;
import static io.ballerina.stdlib.kafka.observability.KafkaMetricsUtil.STAGE_PUBLISHED;
import static io.ballerina.stdlib.kafka.observability.KafkaMetricsUtil.STAGE_RECEIVED;
import static io.ballerina.stdlib.kafka.observability.KafkaMetricsUtil.STAGE_SETTLED;
import static io.ballerina.stdlib.kafka.observability.KafkaMetricsUtil.TYPE_CLIENT;
import static io.ballerina.stdlib.kafka.observability.KafkaMetricsUtil.TYPE_LISTENER;

/**
 * State the {@code event_*} metrics of one Kafka producer, consumer or listener are derived from: the link state and
 * the records taken from the broker that are not yet finished.
 *
 * @since 4.7.0
 */
public class KafkaEventObserver {

    public static final String NATIVE_DATA_KEY = "KafkaEventObserver";

    private static final Logger log = LoggerFactory.getLogger(KafkaEventObserver.class);

    private static final String LISTENER_TYPE_NAME = "Listener";
    private static final String DEFAULT_PORT = "9092";
    private static final KafkaEventObserver DISABLED = new KafkaEventObserver(false, TYPE_CLIENT, null, null);

    private enum LinkState { NEW, UP, DOWN, CLOSED }

    private final boolean enabled;
    private final String type;
    private final String consumerGroup;
    private final String serverAddress;
    private final String serverPort;

    private LinkState linkState = LinkState.NEW;
    private WeakReference<ConsumerRecords<?, ?>> lastHandedOver = new WeakReference<>(null);

    // Records handed to the application and not yet committed
    private final KafkaInflightRecords unsettled = new KafkaInflightRecords();
    // Partitions with an event_inprogress series, so a rebalance can remove them
    private final Set<TopicPartition> bufferedPartitions = new HashSet<>();
    private final Set<TopicPartition> inflightPartitions = new HashSet<>();

    KafkaEventObserver(boolean enabled, String type, String bootstrapServers, String consumerGroup) {
        this.enabled = enabled;
        this.type = type;
        this.consumerGroup = consumerGroup == null || consumerGroup.isEmpty() ? NONE : consumerGroup;
        String[] server = parseServer(bootstrapServers);
        this.serverAddress = server[0];
        this.serverPort = server[1];
    }

    /**
     * Creates the observer of a consumer or listener and attaches it to the Ballerina object.
     */
    public static void attachToConsumer(BObject consumerObject, Properties properties) {
        String type = LISTENER_TYPE_NAME.equals(TypeUtils.getType(consumerObject).getName())
                ? TYPE_LISTENER : TYPE_CLIENT;
        KafkaEventObserver observer = new KafkaEventObserver(ObserveUtils.isMetricsEnabled(), type,
                properties.getProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG),
                properties.getProperty(ConsumerConfig.GROUP_ID_CONFIG));
        observer.registerLink();
        consumerObject.addNativeData(NATIVE_DATA_KEY, observer);
    }

    /**
     * Creates the observer of a producer and attaches it to the Ballerina object.
     */
    public static void attachToProducer(BObject producerObject, String bootstrapServers) {
        KafkaEventObserver observer = new KafkaEventObserver(ObserveUtils.isMetricsEnabled(), TYPE_CLIENT,
                bootstrapServers, null);
        observer.registerLink();
        producerObject.addNativeData(NATIVE_DATA_KEY, observer);
    }

    /**
     * Returns the observer attached to a Ballerina client object, or one that records nothing.
     */
    public static KafkaEventObserver of(BObject object) {
        Object observer = object == null ? null : object.getNativeData(NATIVE_DATA_KEY);
        return observer instanceof KafkaEventObserver ? (KafkaEventObserver) observer : DISABLED;
    }

    /**
     * Returns this observer the first time it is given a poll's records, and one that records nothing after that,
     * because a handler with both a records and a payload parameter binds the same poll twice.
     */
    public synchronized KafkaEventObserver once(ConsumerRecords<?, ?> records) {
        if (!enabled) {
            return this;
        }
        // Compared by identity. Kafka returns one shared instance for every empty poll, so a second empty poll gets
        // the observer that records nothing, which is harmless: there is nothing to record.
        if (lastHandedOver.get() == records) {
            return new KafkaEventObserver(false, type, null, null);
        }
        lastHandedOver = new WeakReference<>(records);
        return this;
    }

    String getType() {
        return type;
    }

    String getConsumerGroup() {
        return consumerGroup;
    }

    String getServerAddress() {
        return serverAddress;
    }

    String getServerPort() {
        return serverPort;
    }

    private boolean isListener() {
        return TYPE_LISTENER.equals(type);
    }

    private String handlerName() {
        return isListener() ? HANDLER_ON_CONSUMER_RECORD : NONE;
    }

    /**
     * Records a poll. A listener's own poll is also timed; a client poll is timed by the runtime.
     * Call on the polling thread while holding the consumer; {@code records} is {@code null} when the poll failed.
     */
    public void polled(KafkaConsumer<?, ?> consumer, ConsumerRecords<?, ?> records, long startNanos,
                       Throwable error) {
        if (!enabled) {
            return;
        }
        try {
            if (error != null) {
                // The consumer may already be closed, so it is not asked for anything else
                if (isListener()) {
                    internalOperation(OPERATION_POLL, NONE, startNanos, error);
                }
                linkState(false);
                return;
            }
            if (isListener()) {
                Set<String> topics = consumer.subscription();
                if (topics.isEmpty()) {
                    topics = new HashSet<>();
                    for (TopicPartition partition : consumer.assignment()) {
                        topics.add(partition.topic());
                    }
                }
                internalOperation(OPERATION_POLL, pollDestination(topics), startNanos, null);
            }
            if (records != null) {
                for (ConsumerRecord<?, ?> record : records) {
                    received(record);
                }
                if (isListener() && !records.isEmpty()) {
                    reportBuffered(records, false);
                }
            }
            linkState((records != null && !records.isEmpty()) || !KafkaUtils.isServerUnavailable(consumer));
        } catch (Throwable t) {
            log.debug("Failed to record a Kafka poll", t);
        }
    }

    /**
     * Records the binding of a listener dispatch's payloads, once per topic. The records leave the buffer either way.
     */
    public void bound(ConsumerRecords<?, ?> records, long startNanos, Throwable error) {
        if (!enabled) {
            return;
        }
        try {
            double durationSecs = seconds(startNanos);
            String errorType = errorType(error);
            Set<String> topics = new HashSet<>();
            for (TopicPartition partition : records.partitions()) {
                topics.add(partition.topic());
            }
            for (String topic : topics) {
                KafkaMetricsUtil.reportDatabindingDuration(context(topic), HANDLER_ON_CONSUMER_RECORD, errorType,
                        durationSecs);
            }
            reportBuffered(records, true);
        } catch (Throwable t) {
            log.debug("Failed to record a Kafka binding", t);
        }
    }

    /**
     * Records the outcome of one send; {@code metadata} is {@code null} when it failed.
     */
    public void sendCompleted(ProducerRecord<?, byte[]> record, RecordMetadata metadata, Throwable error,
                              long startNanos, KafkaProducer<?, ?> producer) {
        if (!enabled) {
            return;
        }
        try {
            Integer partition = metadata != null ? Integer.valueOf(metadata.partition()) : record.partition();
            published(record.topic(), partition, error == null, record.value() == null ? 0 : record.value().length);
            // An idle producer drops its connections, so the link is only judged when a send says something about it
            linkState(error == null || !KafkaUtils.isServerUnavailable(producer));
        } catch (Throwable t) {
            log.debug("Failed to record a Kafka send", t);
        }
    }

    /**
     * Records a successful commit made by the application; {@code committed} is {@code null} for a commit of
     * everything. A failed commit is not recorded here: the consumer keeps its position, so Kafka does not deliver
     * the records again and they stay in flight until a later commit, a rebalance, a seek or the close.
     */
    public void committed(Map<TopicPartition, Long> committed) {
        if (!enabled) {
            return;
        }
        try {
            if (committed == null) {
                settleAll(OUTCOME_ACCEPTED, NONE);
            } else {
                settleBelow(committed, OUTCOME_ACCEPTED, NONE);
            }
        } catch (Throwable t) {
            log.debug("Failed to record a Kafka commit", t);
        }
    }

    /**
     * Records the records handed to the application by one poll. With {@code autoCommit} the connector has just
     * committed them, so they are settled now; otherwise they stay in flight until the application commits.
     */
    public void handedOver(List<ConsumerRecord<?, ?>> records, boolean autoCommit, long startNanos,
                           Throwable error) {
        if (!enabled || records.isEmpty()) {
            return;
        }
        try {
            if (!autoCommit) {
                for (ConsumerRecord<?, ?> record : records) {
                    delivered(record);
                }
                return;
            }
            Set<String> topics = new HashSet<>();
            for (ConsumerRecord<?, ?> record : records) {
                topics.add(record.topic());
            }
            internalOperation(OPERATION_COMMIT, pollDestination(topics), startNanos, error);
            settled(records, error == null ? OUTCOME_ACCEPTED : OUTCOME_RELEASED,
                    error == null ? NONE : REASON_COMMIT_FAILED);
        } catch (Throwable t) {
            log.debug("Failed to record the records handed over", t);
        }
    }

    /**
     * Records the records of one partition the connector seeks back over after a payload error.
     */
    public void releasedFrom(ConsumerRecords<?, ?> records, ConsumerRecord<?, ?> failed) {
        if (!enabled) {
            return;
        }
        try {
            List<ConsumerRecord<?, ?>> released = new ArrayList<>();
            TopicPartition partition = new TopicPartition(failed.topic(), failed.partition());
            for (ConsumerRecord<?, ?> record : records.records(partition)) {
                if (record.offset() >= failed.offset()) {
                    released.add(record);
                }
            }
            settled(released, OUTCOME_RELEASED, REASON_VALIDATION_FAILED);
        } catch (Throwable t) {
            log.debug("Failed to record released records", t);
        }
    }

    /**
     * Records the consumer being closed. Records handed out but never committed go back to the broker, and the
     * in-progress series of the consumer's partitions are removed.
     */
    public synchronized void closed() {
        if (!enabled) {
            return;
        }
        release(unsettled.partitions(), 0, NONE);
        Set<TopicPartition> partitions = new HashSet<>(bufferedPartitions);
        partitions.addAll(inflightPartitions);
        forget(partitions);
        linkClosed();
    }

    /**
     * Records one event arriving from a poll.
     */
    public void received(ConsumerRecord<?, ?> record) {
        if (!enabled) {
            return;
        }
        KafkaMetricsUtil.reportEventStage(eventContext(STAGE_RECEIVED, record.topic(),
                String.valueOf(record.partition())), STAGE_RECEIVED, OUTCOME_SUCCESS, NONE, NONE, 1);
        KafkaMetricsUtil.reportBytesTransferred(context(record.topic()), DIRECTION_INBOUND,
                record.serializedValueSize());
    }

    /**
     * Records a received event the connector dropped without handing it to the application.
     */
    public void discarded(ConsumerRecord<?, ?> record, String outcome, String reason) {
        if (!enabled) {
            return;
        }
        KafkaMetricsUtil.reportEventStage(eventContext(STAGE_RECEIVED, record.topic(),
                String.valueOf(record.partition())), STAGE_RECEIVED, outcome, reason, NONE, 1);
    }

    /**
     * Records one event handed to the broker; {@code partition} is {@code null} when none was chosen.
     */
    public void published(String topic, Integer partition, boolean success, int bytes) {
        if (!enabled) {
            return;
        }
        KafkaMetricsUtil.reportEventStage(eventContext(STAGE_PUBLISHED, topic,
                        partition == null || partition < 0 ? NONE : String.valueOf(partition)),
                STAGE_PUBLISHED, success ? OUTCOME_SUCCESS : OUTCOME_FAILURE, NONE, NONE, 1);
        if (success) {
            KafkaMetricsUtil.reportBytesTransferred(context(topic), DIRECTION_OUTBOUND, bytes);
        }
    }

    /**
     * Records events whose offsets the connector committed itself.
     */
    public void settled(Collection<ConsumerRecord<?, ?>> records, String outcome, String reason) {
        if (!enabled) {
            return;
        }
        for (ConsumerRecord<?, ?> record : records) {
            KafkaMetricsUtil.reportEventStage(eventContext(STAGE_SETTLED, record.topic(),
                    String.valueOf(record.partition())), STAGE_SETTLED, outcome, reason, handlerName(), 1);
        }
    }

    /**
     * Tracks a record handed to the application whose offset is committed later.
     */
    public synchronized void delivered(ConsumerRecord<?, ?> record) {
        if (!enabled) {
            return;
        }
        TopicPartition partition = new TopicPartition(record.topic(), record.partition());
        unsettled.add(partition, record.offset());
        reportInflight(partition);
    }

    /**
     * Settles every tracked record, after a commit of all consumed offsets.
     */
    public synchronized void settleAll(String outcome, String reason) {
        if (!enabled) {
            return;
        }
        for (TopicPartition partition : unsettled.partitions()) {
            settleBelow(partition, Long.MAX_VALUE, outcome, reason);
        }
    }

    /**
     * Settles the tracked records below the committed offset of each partition.
     */
    public synchronized void settleBelow(Map<TopicPartition, Long> committed, String outcome, String reason) {
        if (!enabled) {
            return;
        }
        for (Map.Entry<TopicPartition, Long> entry : committed.entrySet()) {
            settleBelow(entry.getKey(), entry.getValue(), outcome, reason);
        }
    }

    /**
     * Releases tracked records at or after {@code offset}, which will be delivered again.
     */
    public synchronized void release(Collection<TopicPartition> partitions, long offset, String reason) {
        if (!enabled) {
            return;
        }
        for (TopicPartition partition : partitions) {
            if (!unsettled.contains(partition)) {
                continue;
            }
            int released = unsettled.release(partition, offset);
            countSettled(partition, OUTCOME_RELEASED, reason, released);
            reportInflight(partition);
        }
    }

    /**
     * Forgets the partitions a rebalance took away: their records go back to the broker.
     */
    public synchronized void partitionsRevoked(Collection<TopicPartition> partitions) {
        if (!enabled) {
            return;
        }
        release(partitions, 0, REASON_LOCK_LOST);
        forget(partitions);
    }

    // Stops tracking the partitions and removes their in-progress series
    private void forget(Collection<TopicPartition> partitions) {
        for (TopicPartition partition : partitions) {
            unsettled.remove(partition);
            if (bufferedPartitions.remove(partition)) {
                KafkaMetricsUtil.removeInProgress(partitionContext(partition), INPROGRESS_BUFFERED);
            }
            if (inflightPartitions.remove(partition)) {
                KafkaMetricsUtil.removeInProgress(partitionContext(partition), INPROGRESS_INFLIGHT);
            }
        }
    }

    /**
     * Returns a rebalance listener that forgets revoked partitions.
     */
    public ConsumerRebalanceListener rebalanceListener(KafkaConsumer<?, ?> consumer) {
        return new ConsumerRebalanceListener() {
            @Override
            public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                try {
                    partitionsRevoked(partitions);
                    KafkaTracingUtil.releaseRecords(consumer, partitions, 0);
                } catch (Throwable t) {
                    log.debug("Failed to record a Kafka rebalance", t);
                }
            }

            @Override
            public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
            }
        };
    }

    private void settleBelow(TopicPartition partition, long offset, String outcome, String reason) {
        if (!unsettled.contains(partition)) {
            return;
        }
        int settled = unsettled.settleBelow(partition, offset);
        countSettled(partition, outcome, reason, settled);
        reportInflight(partition);
    }

    private void countSettled(TopicPartition partition, String outcome, String reason, int count) {
        KafkaMetricsUtil.reportEventStage(eventContext(STAGE_SETTLED, partition.topic(),
                String.valueOf(partition.partition())), STAGE_SETTLED, outcome, reason, handlerName(), count);
    }

    // A listener hands one poll at a time to its handler, so the buffer is the poll's records per partition until
    // binding starts handing them over
    private synchronized void reportBuffered(ConsumerRecords<?, ?> records, boolean handedToHandler) {
        // A binding that finishes after the close would register the series again
        if (linkState == LinkState.CLOSED) {
            return;
        }
        for (TopicPartition partition : records.partitions()) {
            KafkaMetricsUtil.reportInProgress(partitionContext(partition), INPROGRESS_BUFFERED,
                    handedToHandler ? 0 : records.records(partition).size());
            bufferedPartitions.add(partition);
        }
    }

    synchronized int inflight() {
        return unsettled.size();
    }

    private void reportInflight(TopicPartition partition) {
        KafkaMetricsUtil.reportInProgress(partitionContext(partition), INPROGRESS_INFLIGHT,
                unsettled.size(partition));
        inflightPartitions.add(partition);
    }

    /**
     * Reports whether the client currently has a connection to the broker.
     */
    public synchronized void linkState(boolean up) {
        if (!enabled || linkState == LinkState.CLOSED) {
            return;
        }
        if (up && linkState != LinkState.UP) {
            KafkaMetricsUtil.reportLinksActive(context(), 1);
            linkState = LinkState.UP;
        } else if (!up && linkState == LinkState.UP) {
            // A client still making its first connection has no link to lose; links_active already reads 0
            KafkaMetricsUtil.reportLinksActive(context(), -1);
            linkState = LinkState.DOWN;
        }
    }

    /**
     * Records the client being closed by the application.
     */
    public synchronized void linkClosed() {
        if (!enabled || linkState == LinkState.CLOSED) {
            return;
        }
        if (linkState == LinkState.UP) {
            KafkaMetricsUtil.reportLinksActive(context(), -1);
        }
        linkState = LinkState.CLOSED;
    }

    private void registerLink() {
        if (enabled) {
            KafkaMetricsUtil.reportLinksActive(context(), 0);
        }
    }

    private KafkaEventObserverContext context() {
        return new KafkaEventObserverContext(type, serverAddress, serverPort);
    }

    private KafkaEventObserverContext context(String topic) {
        return new KafkaEventObserverContext(type, serverAddress, serverPort, topic);
    }

    private KafkaEventObserverContext eventContext(String stage, String topic, String partition) {
        KafkaEventObserverContext observerContext = context(topic);
        observerContext.addTag(KafkaEventObserverContext.TAG_CONSUMER_GROUP,
                STAGE_PUBLISHED.equals(stage) ? NONE : consumerGroup);
        observerContext.addTag(KafkaEventObserverContext.TAG_DESTINATION_PARTITION, partition);
        return observerContext;
    }

    private KafkaEventObserverContext partitionContext(TopicPartition partition) {
        KafkaEventObserverContext observerContext = context(partition.topic());
        observerContext.addTag(KafkaEventObserverContext.TAG_CONSUMER_GROUP, consumerGroup);
        observerContext.addTag(KafkaEventObserverContext.TAG_DESTINATION_PARTITION,
                String.valueOf(partition.partition()));
        return observerContext;
    }

    private void internalOperation(String operationType, String destination, long startNanos, Throwable error) {
        KafkaMetricsUtil.reportInternalOperationDuration(context(destination), operationType, errorType(error),
                seconds(startNanos));
    }

    /**
     * Adds the standard identity tags to the runtime's observer context of a Ballerina call, so the runtime's
     * own metrics for it can be filtered like the {@code event_*} metrics.
     */
    public void tagRuntimeContext(ObserverContext context, String destination) {
        if (!enabled || context == null) {
            return;
        }
        context.addTag(KafkaEventObserverContext.TAG_MODULE, MODULE_KAFKA);
        context.addTag(KafkaEventObserverContext.TAG_PROTOCOL, PROTOCOL_KAFKA);
        context.addTag(KafkaEventObserverContext.TAG_TYPE, type);
        context.addTag(KafkaEventObserverContext.TAG_DESTINATION_TEMPLATE,
                destination != null && !destination.isEmpty() ? destination : NONE);
        String instanceUrl = KafkaMetricsUtil.getInstanceUrl();
        if (instanceUrl != null) {
            context.addTag(KafkaEventObserverContext.TAG_INSTANCE_URL, instanceUrl);
        }
    }

    /**
     * Adds the standard identity tags to the observer context of the client call that is running now.
     */
    public void tagRuntimeCall(Environment env, String destination) {
        if (enabled) {
            tagRuntimeContext(ObserveUtils.getObserverContextOfCurrentFrame(env), destination);
        }
    }

    /**
     * Returns the topic every record in a batch came from, or {@code null} when the batch mixes topics.
     */
    public static String singleTopic(ConsumerRecords<?, ?> records) {
        String topic = null;
        for (TopicPartition partition : records.partitions()) {
            if (topic != null && !topic.equals(partition.topic())) {
                return null;
            }
            topic = partition.topic();
        }
        return topic;
    }

    private static double seconds(long startNanos) {
        return (System.nanoTime() - startNanos) / 1_000_000_000.0;
    }

    /**
     * Returns the {@code error.type} tag value for a failure.
     */
    public static String errorType(Throwable error) {
        if (error == null) {
            return NONE;
        }
        if (error instanceof BError bError) {
            String name = TypeUtils.getType(bError).getName();
            return name == null || name.isEmpty() ? OTHER_ERROR : name;
        }
        String name = error.getClass().getSimpleName();
        return name.isEmpty() ? OTHER_ERROR : name;
    }

    // First bootstrap server, lower-cased, so one broker is always one series
    private static String[] parseServer(String bootstrapServers) {
        if (bootstrapServers == null || bootstrapServers.isBlank()) {
            return new String[]{NONE, NONE};
        }
        String server = bootstrapServers.split(",")[0].trim();
        int scheme = server.indexOf("://");
        if (scheme >= 0) {
            server = server.substring(scheme + 3);
        }
        int colon = server.lastIndexOf(':');
        if (colon < 0 || server.endsWith("]")) {
            return new String[]{server.toLowerCase(Locale.ROOT), DEFAULT_PORT};
        }
        String host = server.substring(0, colon);
        if (host.startsWith("[") && host.endsWith("]")) {
            host = host.substring(1, host.length() - 1);
        }
        return new String[]{host.toLowerCase(Locale.ROOT), server.substring(colon + 1)};
    }

    /**
     * Returns the topics, sorted and comma separated, for a {@code destination.template} that spans topics.
     */
    public static String pollDestination(Collection<String> topics) {
        if (topics == null || topics.isEmpty()) {
            return NONE;
        }
        List<String> sorted = new ArrayList<>(topics);
        sorted.sort(String::compareTo);
        return String.join(",", sorted);
    }
}
