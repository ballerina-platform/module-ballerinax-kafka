/*
 * Copyright (c) 2019, WSO2 Inc. (http://www.wso2.org) All Rights Reserved.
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

package io.ballerina.stdlib.kafka.nativeimpl.consumer;

import io.ballerina.runtime.api.Environment;
import io.ballerina.runtime.api.creators.ValueCreator;
import io.ballerina.runtime.api.types.ArrayType;
import io.ballerina.runtime.api.types.IntersectionType;
import io.ballerina.runtime.api.types.RecordType;
import io.ballerina.runtime.api.utils.TypeUtils;
import io.ballerina.runtime.api.values.BArray;
import io.ballerina.runtime.api.values.BDecimal;
import io.ballerina.runtime.api.values.BError;
import io.ballerina.runtime.api.values.BObject;
import io.ballerina.runtime.api.values.BTypedesc;
import io.ballerina.runtime.observability.ObserveUtils;
import io.ballerina.runtime.observability.ObserverContext;
import io.ballerina.stdlib.kafka.observability.KafkaEventObserver;
import io.ballerina.stdlib.kafka.observability.KafkaMetricsUtil;
import io.ballerina.stdlib.kafka.observability.KafkaObservabilityConstants;
import io.ballerina.stdlib.kafka.observability.KafkaTracingUtil;
import io.ballerina.stdlib.kafka.utils.KafkaUtils;
import io.ballerina.stdlib.kafka.utils.ModuleUtils;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.KafkaException;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;

import static io.ballerina.runtime.api.utils.TypeUtils.getReferredType;
import static io.ballerina.stdlib.kafka.utils.KafkaConstants.BOOTSTRAP_SERVERS;
import static io.ballerina.stdlib.kafka.utils.KafkaConstants.CONSTRAINT_VALIDATION;
import static io.ballerina.stdlib.kafka.utils.KafkaConstants.CONSUMER_CONFIG_FIELD_NAME;
import static io.ballerina.stdlib.kafka.utils.KafkaConstants.NATIVE_CONSUMER;
import static io.ballerina.stdlib.kafka.utils.KafkaUtils.createKafkaError;
import static io.ballerina.stdlib.kafka.utils.KafkaUtils.getAutoCommitConfig;
import static io.ballerina.stdlib.kafka.utils.KafkaUtils.getAutoSeekOnErrorConfig;
import static io.ballerina.stdlib.kafka.utils.KafkaUtils.getConsumerRecords;
import static io.ballerina.stdlib.kafka.utils.KafkaUtils.getMilliSeconds;
import static io.ballerina.stdlib.kafka.utils.KafkaUtils.getValuesWithIntendedType;

/**
 * Native function polls the broker to retrieve messages within given timeout.
 */
public class Poll {

    // static init
    private static final ExecutorService executorService = Executors.newCachedThreadPool(new KafkaThreadFactory());

    public static Object poll(Environment env, BObject consumerObject, BDecimal timeout, BTypedesc bTypedesc) {
        KafkaTracingUtil.traceResourceInvocation(env, consumerObject);
        ObserverContext observerContext = ObserveUtils.getObserverContextOfCurrentFrame(env);
        CompletableFuture<Object> balFuture = new CompletableFuture<>();
        KafkaConsumer kafkaConsumer = (KafkaConsumer) consumerObject.getNativeData(NATIVE_CONSUMER);
        RecordType recordType = getRecordType(bTypedesc);
        Thread.startVirtualThread(() -> {
            try {
                Duration duration = Duration.ofMillis(getMilliSeconds(timeout));
                boolean constraintValidation = (boolean) consumerObject.getMapValue(CONSUMER_CONFIG_FIELD_NAME)
                        .get(CONSTRAINT_VALIDATION);
                boolean autoCommit = getAutoCommitConfig(consumerObject);
                boolean autoSeek = getAutoSeekOnErrorConfig(consumerObject);
                BArray consumerRecords;
                String bootstrapServers = (String) consumerObject.getNativeData(BOOTSTRAP_SERVERS);
                synchronized (kafkaConsumer) {
                    ConsumerRecords recordsRetrieved = pollObserved(observerContext, consumerObject, kafkaConsumer,
                            duration);
                    if (recordsRetrieved.isEmpty() && KafkaUtils.isServerUnavailable(kafkaConsumer)) {
                        KafkaMetricsUtil.reportConsumerError(consumerObject,
                                KafkaObservabilityConstants.ERROR_TYPE_POLL);
                        String errorMsg = "Server might not be available at " + bootstrapServers
                                + ". No active connections found.";
                        balFuture.complete(createKafkaError(errorMsg));
                        return;
                    }
                    consumerRecords = getConsumerRecords(consumerObject, recordsRetrieved, recordType,
                            bTypedesc.getDescribingType().isReadOnly(), constraintValidation, autoCommit,
                            kafkaConsumer, autoSeek);
                }
                balFuture.complete(consumerRecords);
            } catch (IllegalStateException | IllegalArgumentException | KafkaException e) {
                // A client poll is timed by the runtime, so only the link state is recorded here.
                KafkaEventObserver.of(consumerObject).polled(kafkaConsumer, null, 0, e);
                KafkaMetricsUtil.reportConsumerError(consumerObject, KafkaObservabilityConstants.ERROR_TYPE_POLL);
                balFuture.complete(createKafkaError("Failed to poll from the Kafka server: " + e.getMessage()));
            } catch (BError e) {
                KafkaMetricsUtil.reportConsumerError(consumerObject, KafkaObservabilityConstants.ERROR_TYPE_POLL);
                balFuture.complete(e);
            }
        });
        return ModuleUtils.getResult(balFuture);
    }

    public static Object pollPayload(Environment env, BObject consumerObject, BDecimal timeout, BTypedesc bTypedesc) {
        KafkaTracingUtil.traceResourceInvocation(env, consumerObject);
        ObserverContext observerContext = ObserveUtils.getObserverContextOfCurrentFrame(env);
        CompletableFuture<Object> balFuture = new CompletableFuture<>();
        KafkaConsumer kafkaConsumer = (KafkaConsumer) consumerObject.getNativeData(NATIVE_CONSUMER);
        Thread.startVirtualThread(() -> {
            try {
                Duration duration = Duration.ofMillis(getMilliSeconds(timeout));
                ArrayType arrayType = (ArrayType) TypeUtils.getImpliedType(bTypedesc.getDescribingType());
                BArray dataArray = ValueCreator.createArrayValue(arrayType);
                boolean constraintValidation = (boolean) consumerObject.getMapValue(CONSUMER_CONFIG_FIELD_NAME)
                        .get(CONSTRAINT_VALIDATION);
                boolean autoCommit = getAutoCommitConfig(consumerObject);
                boolean autoSeek = getAutoSeekOnErrorConfig(consumerObject);
                String bootstrapServers = (String) consumerObject.getNativeData(BOOTSTRAP_SERVERS);
                ConsumerRecords recordsRetrieved;
                synchronized (kafkaConsumer) {
                    recordsRetrieved = pollObserved(observerContext, consumerObject, kafkaConsumer, duration);
                    if (recordsRetrieved.isEmpty() && KafkaUtils.isServerUnavailable(kafkaConsumer)) {
                        KafkaMetricsUtil.reportConsumerError(consumerObject,
                                KafkaObservabilityConstants.ERROR_TYPE_POLL);
                        String errorMsg = "Server might not be available at " + bootstrapServers
                                + ". No active connections found.";
                        balFuture.complete(createKafkaError(errorMsg));
                        return;
                    }
                    if (!recordsRetrieved.isEmpty()) {
                        dataArray = getValuesWithIntendedType(consumerObject, arrayType, kafkaConsumer,
                                recordsRetrieved, constraintValidation, autoCommit, autoSeek);
                    }
                }
                balFuture.complete(dataArray);
            } catch (IllegalStateException | IllegalArgumentException | KafkaException e) {
                // A client poll is timed by the runtime, so only the link state is recorded here.
                KafkaEventObserver.of(consumerObject).polled(kafkaConsumer, null, 0, e);
                KafkaMetricsUtil.reportConsumerError(consumerObject, KafkaObservabilityConstants.ERROR_TYPE_POLL);
                balFuture.complete(createKafkaError("Failed to poll from the Kafka server: " + e.getMessage()));
            } catch (BError bError) {
                KafkaMetricsUtil.reportConsumerError(consumerObject, KafkaObservabilityConstants.ERROR_TYPE_POLL);
                balFuture.complete(bError);
            }
        });
        return ModuleUtils.getResult(balFuture);
    }

    // Call while holding the consumer. A failed poll is recorded where the error is handled.
    private static ConsumerRecords pollObserved(ObserverContext observerContext, BObject consumerObject,
                                                KafkaConsumer kafkaConsumer, Duration duration) {
        KafkaEventObserver observer = KafkaEventObserver.of(consumerObject);
        long startNanos = System.nanoTime();
        ConsumerRecords records = kafkaConsumer.poll(duration);
        observer.polled(kafkaConsumer, records, startNanos, null);
        observer.tagRuntimeContext(observerContext, KafkaEventObserver.singleTopic(records));
        KafkaTracingUtil.traceClientReceive(observerContext, kafkaConsumer, records, observer,
                getAutoCommitConfig(consumerObject));
        return records;
    }

    private static RecordType getRecordType(BTypedesc bTypedesc) {
        RecordType recordType;
        if (bTypedesc.getDescribingType().isReadOnly()) {
            recordType = (RecordType) getReferredType(((IntersectionType) getReferredType(((ArrayType)
                    TypeUtils.getImpliedType(bTypedesc.getDescribingType())).getElementType()))
                    .getConstituentTypes().get(0));
        } else {
            recordType = (RecordType) getReferredType(
                    ((ArrayType) getReferredType(bTypedesc.getDescribingType())).getElementType());
        }
        return recordType;
    }

    static class KafkaThreadFactory implements ThreadFactory {

        @Override
        public Thread newThread(Runnable r) {
            Thread ballerinaKafka = new Thread(r);
            ballerinaKafka.setName("balx-kafka-consumer-network-thread");
            return ballerinaKafka;
        }
    }
}
