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

package io.ballerina.stdlib.kafka.impl;

import io.ballerina.runtime.api.values.BError;
import io.ballerina.stdlib.kafka.api.KafkaListener;
import io.ballerina.stdlib.kafka.utils.KafkaConstants;
import io.ballerina.stdlib.kafka.utils.KafkaUtils;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.WakeupException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Properties;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * {@code KafkaRecordConsumer} This class represents Runnable flow which periodically poll the remote broker and fetch
 * Kafka records.
 */
public class KafkaRecordConsumer {

    private final AtomicBoolean closed = new AtomicBoolean(false);

    private static final Logger logger = LoggerFactory.getLogger(KafkaRecordConsumer.class);

    private KafkaConsumer kafkaConsumer;
    private Duration pollingTimeout = Duration.ofMillis(1000);
    private int pollingInterval = 1000;
    private long stopTimeout = 30000;
    private String groupId;
    private String bootstrapServers;
    private final KafkaListener kafkaListener;
    private final String serviceId;
    private final int consumerId;
    private final ScheduledExecutorService executorService = Executors.newScheduledThreadPool(1);
    private ScheduledFuture pollTaskFuture;

    public KafkaRecordConsumer(KafkaListener kafkaListener, Properties configParams, String serviceId, int consumerId,
                               KafkaConsumer kafkaConsumer) {
        this.serviceId = serviceId;
        this.consumerId = consumerId;
        // Initialize Kafka Consumer.
        if (Objects.isNull(kafkaConsumer)) {
            this.kafkaConsumer = new KafkaConsumer<>(configParams);
        } else {
            this.kafkaConsumer = kafkaConsumer;
        }
        List<String> topics = (List<String>) configParams.get(KafkaConstants.ALIAS_TOPICS.getValue());
        // Subscribe Kafka Consumer to given topics.
        ConsumerRebalanceListener rebalanceListener = kafkaListener.getRebalanceListener(this.kafkaConsumer);
        if (rebalanceListener == null) {
            this.kafkaConsumer.subscribe(topics);
        } else {
            this.kafkaConsumer.subscribe(topics, rebalanceListener);
        }
        this.kafkaListener = kafkaListener;
        if (configParams.get(KafkaConstants.ALIAS_POLLING_TIMEOUT.getValue()) != null) {
            this.pollingTimeout = Duration.ofMillis((Integer)
                    configParams.get(KafkaConstants.ALIAS_POLLING_TIMEOUT.getValue()));
        }
        if (configParams.get(KafkaConstants.ALIAS_POLLING_INTERVAL.getValue()) != null) {
            this.pollingInterval = (Integer) configParams.get(KafkaConstants.ALIAS_POLLING_INTERVAL.getValue());
        }
        this.groupId = (String) configParams.get(ConsumerConfig.GROUP_ID_CONFIG);
        this.bootstrapServers = (String) configParams.get(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG);
    }

    private void poll() {
        long startNanos = System.nanoTime();
        ConsumerRecords recordsRetrieved = null;
        try {
            try {
                // Make thread-safe as kafka does not support multiple thread access
                if (!closed.get()) {
                    recordsRetrieved = this.kafkaConsumer.poll(this.pollingTimeout);
                    this.kafkaListener.onPollCompleted(this.kafkaConsumer, recordsRetrieved, startNanos, null);
                }
            } catch (WakeupException e) {
                // Ignore exception if connection is closing.
                if (!closed.get()) {
                    throw e;
                }
            }
            if (logger.isDebugEnabled()) {
                logger.debug("Kafka service " + this.serviceId + " attached to consumer "
                                     + this.consumerId + " has received " + recordsRetrieved.count() + " records.");
            }
            processRetrievedRecords(recordsRetrieved);
        } catch (KafkaException | IllegalStateException | IllegalArgumentException e) {
            if (recordsRetrieved == null && !closed.get()) {
                this.kafkaListener.onPollCompleted(this.kafkaConsumer, null, startNanos, e);
            }
            this.kafkaListener.onError(e);
            // When un-recoverable exception is thrown we stop scheduling task to the executor.
            // Later at stopConsume() on KafkaRecordConsumer we close the consumer.
            this.pollTaskFuture.cancel(false);
        } catch (BError e) {
            this.kafkaListener.onError(e);
        }
    }

    private void processRetrievedRecords(ConsumerRecords consumerRecords) {
        if (Objects.isNull(consumerRecords)) {
            return;
        }

        if (!consumerRecords.isEmpty()) {
            Semaphore sem = new Semaphore(0);
            KafkaPollCycleFutureListener pollCycleListener = new KafkaPollCycleFutureListener(sem, serviceId);
            this.kafkaListener.onRecordsReceived(consumerRecords, kafkaConsumer, groupId, pollCycleListener);
            // We suspend execution of poll cycle here before moving to the next cycle.
            // Once we receive signal from BVM via KafkaPollCycleFutureListener this suspension is removed
            // We will move to the next polling cycle.
            try {
                sem.acquire();
            } catch (InterruptedException e) {
                this.kafkaListener.onError(e);
                this.pollTaskFuture.cancel(false);
            }
        } else {
            // Check if server is truly unavailable (not just a security/config issue)
            if (KafkaUtils.isServerUnavailable(kafkaConsumer)) {
                Exception serverDownException = new Exception(
                        "Server might not be available at " + this.bootstrapServers + ". No active connections found.");
                this.kafkaListener.onError(serverDownException);
            }
        }
    }

    /**
     * Starts Kafka consumer polling cycles, schedules thread pool for given polling cycle.
     */
    public void consume() {
        final Runnable pollingFunction = () -> poll();
        this.pollTaskFuture = this.executorService.scheduleAtFixedRate(pollingFunction, 0, this.pollingInterval,
                                                                       TimeUnit.MILLISECONDS);
    }

    /**
     * Returns current consumer id.
     *
     * @return consumer id integer.
     */
    public int getConsumerId() {
        return this.consumerId;
    }

    /**
     * Stops Kafka consumer polling cycles, schedules consumer close and shutdowns scheduled thread pool.
     */
    public void gracefulStopConsume() {
        // Make closed true, therefore poll function stops polling, and make stop operation thread-safe
        closed.set(true);
        this.kafkaConsumer.wakeup();
        final Runnable stopFunction = () -> this.kafkaConsumer.close();
        this.executorService.schedule(stopFunction, 0, TimeUnit.MILLISECONDS);
        this.executorService.shutdown();
    }

    /**
     * Stops Kafka consumer polling cycles, forcefully shutdowns scheduled thread pool and closes the consumer instance.
     */
    public void immediateStopConsume() {
        // Make closed true, therefore poll function stops polling, and make stop operation thread-safe
        closed.set(true);
        this.kafkaConsumer.wakeup();
        this.pollTaskFuture.cancel(true);
        this.executorService.shutdownNow();
        try {
            this.executorService.awaitTermination(stopTimeout, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            // (Re-)Cancel if current thread also interrupted
            this.executorService.shutdownNow();
            // Preserve interrupt status
            Thread.currentThread().interrupt();
        }
        this.kafkaConsumer.close(Duration.ofMillis(0));
    }

    /**
     * Stops Kafka consumer polling cycles and forcefully shutdowns scheduled thread pool.
     */
    public void stopScheduledPollTask() {
        closed.set(true);
        this.kafkaConsumer.wakeup();
        this.pollTaskFuture.cancel(true);
        this.executorService.shutdownNow();
        try {
            this.executorService.awaitTermination(stopTimeout, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            this.executorService.shutdownNow();
            Thread.currentThread().interrupt();
        }
        this.kafkaConsumer.unsubscribe();
    }
}
