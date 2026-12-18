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

import io.ballerina.runtime.observability.ObserveUtils;
import io.ballerina.runtime.observability.ObserverContext;
import io.ballerina.runtime.observability.tracer.BSpan;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Supplier;

/**
 * Traces the transaction of a producer: the commit or rollback is a span that links to the transaction's sends. A
 * producer has one transaction at a time; strands that share a producer inside transactions share this state.
 *
 * @since 4.7.0
 */
public final class KafkaTransactionTrace {

    private static final Logger log = LoggerFactory.getLogger(KafkaTransactionTrace.class);

    private final Supplier<KafkaEventObserver> observer;
    private final List<KafkaSpanLink> links = new ArrayList<>();
    private final Set<String> topics = new TreeSet<>();
    private int operations = 0;
    private boolean started = false;
    private BSpan parentSpan = null;
    private String serviceName = null;

    public KafkaTransactionTrace(Supplier<KafkaEventObserver> observer) {
        this.observer = observer;
    }

    // sendContext is the observer context of the send, taken on its strand.
    public synchronized void record(ObserverContext sendContext, String topic, List<KafkaSpanLink> sendLinks) {
        if (!ObserveUtils.isTracingEnabled() || sendLinks.isEmpty()) {
            return;
        }
        try {
            if (!started) {
                started = true;
                ObserverContext parent = sendContext.getParent();
                parentSpan = parent == null ? null : parent.getSpan();
                serviceName = parent != null ? parent.getServiceName() : sendContext.getServiceName();
            }
            topics.add(topic);
            for (KafkaSpanLink link : sendLinks) {
                operations++;
                if (links.size() < KafkaObservabilityConstants.MAX_SPAN_LINKS) {
                    links.add(link);
                }
            }
        } catch (Throwable t) {
            log.debug("Failed to trace a send of a Kafka transaction", t);
        }
    }

    public synchronized void finish(boolean committed, boolean failed) {
        try {
            if (started) {
                traceEnd(committed, failed);
            }
        } catch (Throwable t) {
            log.debug("Failed to trace the end of a Kafka transaction", t);
        } finally {
            links.clear();
            topics.clear();
            operations = 0;
            started = false;
            parentSpan = null;
            serviceName = null;
        }
    }

    private void traceEnd(boolean committed, boolean failed) {
        String action = committed ? KafkaObservabilityConstants.ACTION_COMMIT
                : KafkaObservabilityConstants.ACTION_ROLLBACK;
        String operation = KafkaTracingUtil.operationName(KafkaObservabilityConstants.OBJECT_TRANSACTION, action);
        String service = serviceName != null ? serviceName : KafkaMetricsUtil.MODULE_KAFKA;
        BSpan span = parentSpan != null ? BSpan.start(parentSpan, service, operation, true)
                : BSpan.start(service, operation, true);
        Map<String, String> tags = KafkaTracingUtil.eventSpanTags(observer.get(),
                KafkaEventObserver.pollDestination(topics));
        tags.put(KafkaEventObserverContext.TAG_EVENT_STAGE, KafkaMetricsUtil.STAGE_PUBLISHED);
        if (!failed) {
            tags.put(KafkaEventObserverContext.TAG_EVENT_OUTCOME, committed
                    ? KafkaObservabilityConstants.OUTCOME_COMMITTED
                    : KafkaObservabilityConstants.OUTCOME_ROLLED_BACK);
        }
        tags.put(KafkaObservabilityConstants.TAG_EVENT_BATCH_SIZE, String.valueOf(operations));
        span.addTags(tags);
        links.forEach(link -> link.addTo(span));
        KafkaTracingUtil.finishSpan(span, failed);
    }
}
