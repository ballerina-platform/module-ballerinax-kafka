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
import io.ballerina.runtime.observability.tracer.BSpan;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.ref.WeakReference;
import java.util.Map;

/**
 * Observer context of one listener dispatch. A dispatch of one record makes the handler span a child of the
 * producer span; a dispatch of several records cannot have several parents, so the handler span links to them.
 *
 * @since 4.7.0
 */
public class KafkaRecordsObserverContext extends KafkaObserverContext {

    private static final Logger log = LoggerFactory.getLogger(KafkaRecordsObserverContext.class);

    private final WeakReference<ConsumerRecords<?, ?>> records;
    private final WeakReference<KafkaEventObserver> observer;
    private final WeakReference<KafkaConsumer<?, ?>> consumer;

    // consumer is the one whose commit settles the records, or null when they are committed automatically
    public KafkaRecordsObserverContext(String clientId, String url, ConsumerRecords<?, ?> records,
                                       KafkaEventObserver observer, KafkaConsumer<?, ?> consumer) {
        super(KafkaObservabilityConstants.CONTEXT_CONSUMER, clientId, url);
        this.records = new WeakReference<>(records);
        this.observer = new WeakReference<>(observer);
        this.consumer = new WeakReference<>(consumer);
        if (records.count() == 1) {
            Map<String, String> traceContext = KafkaTracingUtil.traceHeadersOf(records.iterator().next().headers());
            if (!traceContext.isEmpty()) {
                addProperty(ObservabilityConstants.PROPERTY_TRACE_PROPERTIES, traceContext);
            }
        }
    }

    @Override
    public void setSpan(BSpan span) {
        super.setSpan(span);
        try {
            KafkaEventObserver eventObserver = observer.get();
            if (eventObserver != null) {
                KafkaTracingUtil.traceListenerReceive(span, records.get(), eventObserver, consumer.get());
            }
        } catch (Throwable t) {
            log.debug("Failed to tag a Kafka handler span", t);
        }
    }
}
